// One SQLite connection, owned from lock through unlock. SQL, admission and
// eviction live in Blood. No borrowed Blood buffer survives an FFI call.
#ifdef __APPLE__
#define _DARWIN_C_SOURCE
#else
#define _POSIX_C_SOURCE 200809L
#endif
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <sqlite3.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <time.h>
#include <unistd.h>

static sqlite3 *db;
static sqlite3_stmt *cursor;
static sqlite3_blob *payload;

// Deep lookups revisit the same stamp and narrow parent directories. Only
// use these bytes inside a verified SQLite read transaction, after opening
// its first BLOB. The first read revalidates the pager against other processes.
enum { HOT = 16 };
static struct tiny {
    uint8_t name[128], data[1024];
    size_t length, size;
} hot[HOT], *current;
static uint32_t version;
static size_t populated, next_hot;

enum { STATEMENTS = 5 };
static sqlite3_stmt *prepared[STATEMENTS];
static pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
static int directory = -1;
static int (*cancelled)(void);

// Coalesce repeated lookups before binding them to the temporary hit table.
// Only the first occurrence copies a key. A walk revisits its first few
// ancestors most often. All accesses hold the same lock as the connection.
// Reserve space for 256 maximum-length keys on first use. A static 1 MiB
// array can back unrelated globals with 2 MiB huge pages even on idle mounts.
enum { HITS = 256, HIT_BYTES = HITS * 4096 };
static struct {
    uint64_t hash;
    uint32_t offset, len, seq;
} hits[HITS];
static uint8_t *names;
static uint32_t used, name_bytes, visits;

// A kernel can split one 1 MiB block into dozens of smaller reads. If Blood
// cannot admit a block to disk it may keep it here for those requests. The
// database mutex covers both calls. No pages are touched on a normal mount.
enum { BUFFER_COUNT = 4, BUFFER_SIZE = 1 << 20 };
static struct {
    uint8_t key[80], bytes[BUFFER_SIZE];
    size_t key_len, len;
} buffers[BUFFER_COUNT];
static size_t buffered, next_buffer;

void ghfs_db_buffer(const uint8_t *key, size_t n, const uint8_t *data, size_t len) {
    if (!n || n > sizeof(buffers[0].key) || !len || len > BUFFER_SIZE) return;
    size_t i = next_buffer;
    next_buffer = (i + 1) % BUFFER_COUNT;
    if (buffered < BUFFER_COUNT) ++buffered;
    memcpy(buffers[i].key, key, n);
    buffers[i].key_len = n;
    memcpy(buffers[i].bytes, data, len);
    buffers[i].len = len;
}

int32_t ghfs_db_buffer_read(const uint8_t *key, size_t n, uint64_t expected,
                            uint64_t offset, uint8_t *dest, size_t len) {
    if (offset > expected || len > expected - offset) return 0;
    for (size_t i = 0; i < buffered; ++i) {
        if (buffers[i].key_len == n && buffers[i].len == expected &&
            !memcmp(buffers[i].key, key, n)) {
            if (len) memcpy(dest, buffers[i].bytes + offset, len);
            return 1;
        }
    }
    return 0;
}

// Installed before mount workers start. Standalone cache clients use a
// blocking lock and do not require a filesystem adapter.
void ghfs_db_on_cancel(int (*check)(void)) { cancelled = check; }

static int failure(int rc) {
    switch (rc & 255) {
    case SQLITE_OK: return 0;
    case SQLITE_READONLY: case SQLITE_PERM: case SQLITE_AUTH: return -EACCES;
    case SQLITE_BUSY: case SQLITE_LOCKED: return -EBUSY;
    case SQLITE_NOMEM: return -ENOMEM;
    case SQLITE_FULL: return -ENOSPC;
    case SQLITE_TOOBIG: return -EFBIG;
    default: return -EIO;
    }
}

// A shrink/prune may span many bounded transactions. Keep another writer
// from refilling the file between batches. The directory is private to ghfs.
static int acquire(void) {
    if (directory < 0) return 0;
    while (flock(directory, LOCK_EX | (cancelled ? LOCK_NB : 0)) != 0) {
        if (errno == EINTR) continue;
        if (!cancelled || errno != EWOULDBLOCK) return -errno;
        if (cancelled()) return -EINTR;
        const struct timespec delay = { .tv_nsec = 5000000 };
        nanosleep(&delay, NULL);
    }
    return 0;
}

int32_t ghfs_db_lock(void) {
    pthread_mutex_lock(&mutex);
    int rc = acquire();
    if (rc) pthread_mutex_unlock(&mutex);
    return rc;
}

void ghfs_db_unlock(void) {
    sqlite3_blob_close(payload);
    payload = NULL;
    current = NULL;
    sqlite3_finalize(cursor);
    cursor = NULL;
    if (db && !sqlite3_get_autocommit(db))
        sqlite3_exec(db, "ROLLBACK", NULL, NULL, NULL);
    if (directory >= 0) flock(directory, LOCK_UN);
    pthread_mutex_unlock(&mutex);
}

int32_t ghfs_db_open(const unsigned char *path, size_t n) {
    if (n == 0 || n >= PATH_MAX || memchr(path, 0, n)) return -EINVAL;
    buffered = next_buffer = 0;
    free(names);
    names = NULL;
    populated = next_hot = 0;
    current = NULL;
    used = name_bytes = visits = 0;
    char name[PATH_MAX];
    memcpy(name, path, n);
    name[n] = 0;
    for (size_t i = 0; i < STATEMENTS; ++i) {
        sqlite3_finalize(prepared[i]);
        prepared[i] = NULL;
    }
    if (db) sqlite3_close(db);
    db = NULL;
    if (directory >= 0) close(directory);
    char *slash = strrchr(name, '/');
    if (slash) *slash = 0;
    directory = open(!slash ? "." : slash == name ? "/" : name,
                     O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (directory < 0) return -errno;
    if (slash) *slash = '/';
    int rc = acquire();
    if (rc) return rc;

    int flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_NOMUTEX;
#ifdef SQLITE_OPEN_NOFOLLOW
    flags |= SQLITE_OPEN_NOFOLLOW;
#endif
    rc = sqlite3_open_v2(name, &db, flags, NULL);
    if (rc != SQLITE_OK) {
        int err = db ? sqlite3_system_errno(db) : 0;
        sqlite3_close(db);
        db = NULL;
        return err > 0 ? -err : failure(rc);
    }
    sqlite3_busy_timeout(db, 5000);
    return 0;
}

static int bind_arguments(sqlite3_stmt *s, const void *a, size_t na, const void *b, size_t nb,
                          sqlite3_destructor_type lifetime) {
    int argc = sqlite3_bind_parameter_count(s);
    int rc = SQLITE_OK;
    if (argc > 0) rc = sqlite3_bind_blob64(s, 1, na ? a : "", na, lifetime);
    if (argc > 1 && !rc) rc = sqlite3_bind_blob64(s, 2, nb ? b : "", nb, lifetime);
    return rc;
}

// Scripts are trusted program text. External keys and values are always BLOB
// parameters. SELECT and PRAGMA may return a single non-negative scalar.
int64_t ghfs_db_run(const char *sql, size_t n, const void *a, size_t na,
                    const void *b, size_t nb) {
    if (!db || n > INT_MAX) return -EINVAL;
    const char *end = sql + n;
    int64_t result = 0;
    while (sql < end) {
        sqlite3_stmt *s = NULL;
        const char *tail;
        int rc = sqlite3_prepare_v2(db, sql, (int)(end - sql), &s, &tail);
        if (rc != SQLITE_OK) return failure(rc);
        if (!s) break;
        rc = bind_arguments(s, a, na, b, nb, SQLITE_STATIC);
        if (rc == SQLITE_OK) {
            while ((rc = sqlite3_step(s)) == SQLITE_ROW)
                result = sqlite3_column_int64(s, 0);
        }
        int end_rc = sqlite3_finalize(s);
        if (rc != SQLITE_DONE) return failure(rc);
        if (end_rc != SQLITE_OK) return failure(end_rc);
        sql = tail;
    }
    return result < 0 ? -EIO : result;
}

// Open the incremental BLOB before resetting the catalog lookup. Both
// operations then use one SQLite read transaction and one set of file locks.
// Return the length plus one so an empty value is distinct from a miss.
int32_t ghfs_db_payload(uint32_t slot, const void *key, size_t n, uint64_t limit) {
    if (slot >= STATEMENTS || !prepared[slot] || limit >= INT_MAX) return -EINVAL;
    current = NULL;
    uint32_t generation;
    int reuse = payload && n && n <= sizeof(hot[0].name) &&
        sqlite3_txn_state(db, "main") == SQLITE_TXN_READ &&
        sqlite3_file_control(db, "main", SQLITE_FCNTL_DATA_VERSION, &generation) == SQLITE_OK;
    if (reuse) {
        // The pager counter covers commits on this connection and others.
        if (generation != version) { version = generation; populated = next_hot = 0; }
        for (size_t i = 0; i < populated; ++i) {
            if (n == hot[i].length && !memcmp(hot[i].name, key, n) && hot[i].size <= limit) {
                current = &hot[i];
                return (int)current->size + 1;
            }
        }
    }
    sqlite3_stmt *s = prepared[slot];
    int rc = sqlite3_bind_blob64(s, 1, n ? key : "", n, SQLITE_STATIC);
    if (rc == SQLITE_OK) rc = sqlite3_step(s);
    int found = 0;
    if (rc == SQLITE_ROW) {
        sqlite3_int64 id = sqlite3_column_int64(s, 0);
        sqlite3_int64 size = sqlite3_column_int64(s, 1);
        if (id < 0 || (uint64_t)size > limit) rc = SQLITE_CORRUPT;
        else if (payload) rc = sqlite3_blob_reopen(payload, id);
        else rc = sqlite3_blob_open(db, "main", "payload", "data", id, 0, &payload);
        if (rc == SQLITE_OK && sqlite3_blob_bytes(payload) != size) rc = SQLITE_CORRUPT;
        if (rc == SQLITE_OK) found = (int)size + 1;
    } else if (rc == SQLITE_DONE) rc = SQLITE_OK;
    sqlite3_reset(s);
    sqlite3_clear_bindings(s);
    if (rc == SQLITE_OK && reuse && found > 1 && (size_t)found - 1 <= sizeof(hot[0].data)) {
        struct tiny *p = &hot[next_hot];
        rc = sqlite3_blob_read(payload, p->data, found - 1, 0);
        if (rc != SQLITE_OK) { populated = next_hot = 0; return failure(rc); }
        memcpy(p->name, key, n);
        p->length = n;
        p->size = (size_t)found - 1;
        current = p;
        if (populated < HOT) ++populated;
        next_hot = (next_hot + 1) % HOT;
    }
    return rc == SQLITE_OK ? found : failure(rc);
}

int32_t ghfs_db_read(uint64_t offset, void *dest, size_t n) {
    if (!payload) return -EINVAL;
    size_t size = current ? current->size : (size_t)sqlite3_blob_bytes(payload);
    if (offset > size || n > size - offset) return -EINVAL;
    if (!n) return 0;
    if (!current) return failure(sqlite3_blob_read(payload, dest, (int)n, (int)offset));
    memcpy(dest, current->data + offset, n);
    return 0;
}

// A small prefix range is the only query that lives across calls. Copy both
// bounds and finalize the cursor even if the caller stops before EOF.
int32_t ghfs_db_rows(const char *sql, size_t n, const void *a, size_t na,
                     const void *b, size_t nb) {
    if (!db || cursor || n > INT_MAX) return -EINVAL;
    int rc = sqlite3_prepare_v2(db, sql, (int)n, &cursor, NULL);
    if (!cursor && rc == SQLITE_OK) return -EINVAL;
    if (rc == SQLITE_OK) rc = bind_arguments(cursor, a, na, b, nb, SQLITE_TRANSIENT);
    return failure(rc);
}

int32_t ghfs_db_next(void *dest, size_t cap) {
    if (!cursor) return -EINVAL;
    int rc = sqlite3_step(cursor);
    if (rc == SQLITE_DONE) return 0;
    if (rc != SQLITE_ROW) return failure(rc);
    const void *src = sqlite3_column_blob(cursor, 0);
    int n = sqlite3_column_bytes(cursor, 0);
    if (n < 0 || (size_t)n > cap || (n && !src)) return -EIO;
    if (n) memcpy(dest, src, n);
    return n + 1;
}

// A rollback-journal vacuum commits a smaller logical image before the OS
// truncates the file. SIGKILL between those steps can leave unused tail
// pages. Use SQLite's own handle so we never close a second descriptor and
// accidentally release the process's POSIX locks. Zero means stat only.
int64_t ghfs_db_file_size(uint64_t trim_to) {
    if (!db) return -EINVAL;
    sqlite3_file *file = NULL;
    int rc = sqlite3_file_control(db, "main", SQLITE_FCNTL_FILE_POINTER, &file);
    if (rc != SQLITE_OK || !file || !file->pMethods) return -EIO;
    sqlite3_int64 size;
    rc = file->pMethods->xFileSize(file, &size);
    if (rc != SQLITE_OK) return failure(rc);
    if (!trim_to) return size;
    if (sqlite3_get_autocommit(db) || size < 0 || trim_to > (uint64_t)size) return -EIO;
    if (trim_to == (uint64_t)size) return size;
    rc = file->pMethods->xTruncate(file, (sqlite3_int64)trim_to);
    if (rc == SQLITE_OK) rc = file->pMethods->xSync(file, SQLITE_SYNC_FULL);
    return rc == SQLITE_OK ? (int64_t)trim_to : failure(rc);
}

// Persistent statements for hot paths. Bind only for the duration of a call
// and always reset, including errors, before returning to the caller.
int32_t ghfs_db_prepare(uint32_t slot, const char *sql, size_t len) {
    if (!db || slot >= STATEMENTS || prepared[slot] || len > INT_MAX) return -EINVAL;
    return failure(sqlite3_prepare_v3(db, sql, (int)len, SQLITE_PREPARE_PERSISTENT,
                                      &prepared[slot], NULL));
}

int32_t ghfs_db_step(uint32_t slot, const void *key, size_t n,
                     uint64_t *cells, size_t cap) {
    if (slot >= STATEMENTS || !prepared[slot]) return -EINVAL;
    sqlite3_stmt *s = prepared[slot];
    int columns = sqlite3_column_count(s);
    if (columns < 0 || (size_t)columns > cap) return -EINVAL;
    int rc = sqlite3_bind_blob64(s, 1, n ? key : "", n, SQLITE_STATIC);
    if (rc == SQLITE_OK) rc = sqlite3_step(s);
    int found = rc == SQLITE_ROW;
    if (found) {
        for (int i = 0; i < columns; ++i)
            cells[i] = (uint64_t)sqlite3_column_int64(s, i);
        rc = sqlite3_step(s);
    }
    sqlite3_reset(s);
    sqlite3_clear_bindings(s);
    return rc == SQLITE_DONE ? found : failure(rc);
}

// SQLite can consume both borrowed buffers in place. Always clear bindings
// before Blood can drop or reuse them, including when the quota is reached.
int32_t ghfs_db_write(uint32_t slot, const void *key, size_t n, const void *value, size_t len) {
    if (slot >= STATEMENTS || !prepared[slot]) return -EINVAL;
    sqlite3_stmt *s = prepared[slot];
    int rc = bind_arguments(s, key, n, value, len, SQLITE_STATIC);
    if (rc == SQLITE_OK) rc = sqlite3_step(s);
    sqlite3_reset(s);
    sqlite3_clear_bindings(s);
    return rc == SQLITE_DONE ? 0 : failure(rc);
}

// Zero asks Blood to publish the batch before the next key. Reserve enough
// room for one maximal key so a long name can never overflow the buffer.
uint32_t ghfs_db_hit(const void *key, size_t n, uint64_t hash, uint64_t reserve) {
    if (used >= HITS || n > HIT_BYTES - name_bytes) return 0;
    if (!names && !(names = malloc(HIT_BYTES))) return 0;
    uint32_t i = 0;
    while (i < used && (hash != hits[i].hash || n != hits[i].len ||
           (n && memcmp(names + hits[i].offset, key, n)))) ++i;
    if (i == used) {
        hits[i].hash = hash;
        hits[i].offset = name_bytes;
        hits[i].len = (uint32_t)n;
        if (n) memcpy(names + name_bytes, key, n);
        name_bytes += (uint32_t)n;
        ++used;
    }
    hits[i].seq = ++visits;
    return used == HITS || reserve > HIT_BYTES - name_bytes ? 0 : visits;
}

int32_t ghfs_db_stage_hits(uint32_t slot) {
    uint32_t count = used;
    used = name_bytes = visits = 0;
    if (!count) return 0;
    if (slot >= STATEMENTS || !prepared[slot]) return -EINVAL;
    sqlite3_stmt *s = prepared[slot];
    for (uint32_t i = 0; i < count; i++) {
        int rc = sqlite3_bind_blob(s, 1, names + hits[i].offset, (int)hits[i].len, SQLITE_STATIC);
        if (rc == SQLITE_OK) rc = sqlite3_bind_int64(s, 2, hits[i].seq);
        if (rc == SQLITE_OK) rc = sqlite3_step(s);
        sqlite3_reset(s);
        sqlite3_clear_bindings(s);
        if (rc != SQLITE_DONE) return failure(rc);
    }
    return (int32_t)count;
}

// A scalar statement with one integer argument, such as DELETE ... RETURNING.
// The second step finishes the write. No matching row returns zero.
int64_t ghfs_db_scalar(uint32_t slot, uint64_t arg) {
    if (slot >= STATEMENTS || !prepared[slot] || arg > INT64_MAX) return -EINVAL;
    sqlite3_stmt *s = prepared[slot];
    int rc = sqlite3_bind_int64(s, 1, (sqlite3_int64)arg);
    if (rc == SQLITE_OK) rc = sqlite3_step(s);
    int64_t value = 0;
    if (rc == SQLITE_ROW) {
        value = sqlite3_column_int64(s, 0);
        rc = sqlite3_step(s);
    }
    sqlite3_reset(s);
    sqlite3_clear_bindings(s);
    if (rc != SQLITE_DONE) return failure(rc);
    return value < 0 ? -EIO : value;
}

int32_t ghfs_db_has_journal(void) {
    const char *name = db ? sqlite3_db_filename(db, "main") : NULL;
    const char *journal = name ? sqlite3_filename_journal(name) : NULL;
    return journal && access(journal, F_OK) == 0;
}

// Sample the open rollback journal after a write. Use SQLite's handle so
// this also works with a journal buffered by the VFS.
int64_t ghfs_db_journal_bytes(void) {
    sqlite3_file *journal = NULL;
    int rc = sqlite3_file_control(db, "main", SQLITE_FCNTL_JOURNAL_POINTER, &journal);
    if (rc != SQLITE_OK || !journal || !journal->pMethods) return -EIO;
    sqlite3_int64 bytes;
    rc = journal->pMethods->xFileSize(journal, &bytes);
    return rc == SQLITE_OK ? bytes : failure(rc);
}

// SQLite yields one row per moved or discarded page. Finalizing between
// rows ends the statement at that point. An explicit transaction remains
// open for its caller to commit or roll back.
int32_t ghfs_db_vacuum(uint64_t pages, uint64_t stop_at) {
    if (!pages) return 0;
    sqlite3_stmt *s = NULL;
    int rc = sqlite3_prepare_v2(db, "PRAGMA incremental_vacuum", -1, &s, NULL);
    if (rc != SQLITE_OK) return failure(rc);
    int64_t bytes = 0;
    while ((rc = sqlite3_step(s)) == SQLITE_ROW) {
        bytes = ghfs_db_journal_bytes();
        if (bytes < 0 || (uint64_t)bytes >= stop_at || --pages == 0) break;
    }
    int end = sqlite3_finalize(s);
    if (bytes < 0) return (int32_t)bytes;
    if (rc != SQLITE_ROW && rc != SQLITE_DONE) return failure(rc);
    return failure(end);
}

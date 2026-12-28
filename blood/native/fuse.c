// Linux ABI glue. Blood owns inode identity, file handles, and directory
// contents. libfuse owns the mount handshake, thread pool, and signal handlers.
#define _GNU_SOURCE
#define FUSE_USE_VERSION 312
#include <fuse3/fuse_lowlevel.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <time.h>
#include <unistd.h>
#ifdef __GLIBC__
#include <malloc.h>
#include <stdatomic.h>
#endif

extern int32_t ghfs_fuse_lookup(const void *, size_t, const char *, size_t,
                                uint64_t *, size_t, uint8_t *, size_t);
extern void ghfs_set_reader(int32_t);
extern int32_t ghfs_fuse_read(const uint8_t *, size_t, uint64_t, char *, size_t);
extern int32_t ghfs_fuse_snapshot(const uint8_t *, size_t, uint64_t);
extern int32_t ghfs_fuse_page(uint64_t, const uint8_t *, size_t, const uint8_t *, size_t,
                             const uint8_t *, size_t, uint64_t, int32_t);
extern int32_t ghfs_fuse_capacity(uint64_t *, size_t);

enum { ID, MODE, SIZE, MODIFIED, ATTRS };
enum { BUCKETS = 16384, PLUS_MAX = 128 << 20, INODE_MAX = 192 << 20, STREAM_MAX = 96 << 20 };
static const double ttl = 1.0;

// Each successful LOOKUP or READDIRPLUS pins one reference until FORGET.
// Also take transient references while a worker is using the immutable bytes.
// Never hold this mutex across a filesystem callback, network I/O or a reply.
struct inode {
    struct inode *next;
    struct snapshot *current; // Weak pointer to the most recent live listing.
    uint64_t attr[ATTRS], refs;
    size_t len;
    uint8_t data[];
};
struct snapshot {
    size_t refs, meta, len;
    double expires;
    uint64_t revision;
    uint8_t bytes[];
};
struct stream {
    struct stream *next, *prev;
    struct inode *dir;
    struct snapshot *view;
    int names_only;
    pthread_mutex_t lock;
};
static pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
static struct inode *table[BUCKETS];
static struct stream *streams;
static size_t inode_bytes, stream_bytes;
static uid_t owner;
static gid_t group;

// A completed READDIRPLUS has already populated the kernel's dentries.
// Avoid publishing them again during the first half of their lifetime.
// Missing kernel entries still go through normal LOOKUP.
enum { RECENT = 64 };
static struct publication {
    uint64_t directory, revision;
    double expires;
} recent[RECENT];

static void fs_init(void *data, struct fuse_conn_info *conn) {
    (void)data;
    // Search tools can consume a whole directory before opening any files.
    // Linux's adaptive mode then stops requesting attributes after page one,
    // forcing a separate LOOKUP per file once the one-second TTL expires.
    // Supply attributes on every page, still bounded by PLUS_MAX in retain().
    conn->want &= ~FUSE_CAP_READDIRPLUS_AUTO;
    owner = getuid();
    group = getgid();
}

// libfuse records a signal before joining the workers in session_loop_mt.
// Keep that state visible to blocked HTTP and lock operations, including
// background refreshes that may outlive the session itself.
static struct fuse_session *active;
static int stopping;

static void set_active(struct fuse_session *session) {
    pthread_mutex_lock(&mutex);
    active = session;
    stopping = session == NULL;
    pthread_mutex_unlock(&mutex);
}

int ghfs_mount_stopped(void) {
    pthread_mutex_lock(&mutex);
    if (active && fuse_session_exited(active)) stopping = 1;
    int rc = stopping;
    pthread_mutex_unlock(&mutex);
    return rc;
}

static struct inode **find_node(fuse_ino_t id) {
    struct inode **p = &table[id % BUCKETS];
    while (*p && (*p)->attr[ID] != id) p = &(*p)->next;
    return p;
}

static struct stat attributes(const uint64_t *);

// Return the original inode for a repeated lookup. A hash collision must
// never serve another file's bytes. Directory paths can advance in time.
static int retain(const uint64_t *attr, const void *data, size_t n, size_t limit,
                  struct fuse_entry_param *child) {
    pthread_mutex_lock(&mutex);
    struct inode **p = find_node(attr[ID]), *node = *p;
    int rc = 0;
    if (node) {
        if (n != node->len || memcmp(data, node->data, n)) rc = -EIO;
        else {
            // Keep the live inode's timestamps even if a prune removed its
            // first-observation record before another alias reached LOOKUP.
            if (child && !S_ISDIR(attr[MODE])) child->attr = attributes(node->attr);
            node->refs++;
        }
    } else if (inode_bytes + sizeof(*node) + n > limit || !(node = malloc(sizeof(*node) + n))) {
        rc = -ENOMEM;
    } else {
        inode_bytes += sizeof(*node) + n;
        memcpy(node->attr, attr, sizeof(node->attr));
        node->refs = 1;
        node->len = n;
        memcpy(node->data, data, n);
        node->next = NULL;
        node->current = NULL;
        *p = node;
    }
    pthread_mutex_unlock(&mutex);
    return rc;
}

static struct inode *borrow(fuse_ino_t id) {
    pthread_mutex_lock(&mutex);
    struct inode *node = *find_node(id);
    if (node) node->refs++;
    pthread_mutex_unlock(&mutex);
    return node;
}

static void drop(fuse_ino_t id, uint64_t count) {
    pthread_mutex_lock(&mutex);
    struct inode **p = find_node(id), *node = *p;
    if (node && node->refs <= count && id != FUSE_ROOT_ID) {
        *p = node->next;
        inode_bytes -= sizeof(*node) + node->len;
        free(node);
    } else if (node && node->refs > count) {
        node->refs -= count;
    }
    pthread_mutex_unlock(&mutex);
}

static void fs_forget(fuse_req_t req, fuse_ino_t id, uint64_t n) {
    drop(id, n);
    fuse_reply_none(req);
}

static void fs_forget_multi(fuse_req_t req, size_t count, struct fuse_forget_data *items) {
    for (size_t i = 0; i < count; i++) drop(items[i].ino, items[i].nlookup);
    fuse_reply_none(req);
}

static struct stat attributes(const uint64_t *a) {
    return (struct stat){
        .st_ino = a[ID], .st_mode = (mode_t)a[MODE],
        .st_nlink = S_ISDIR(a[MODE]) ? 2 : 1, .st_uid = owner, .st_gid = group,
        .st_size = (off_t)a[SIZE], .st_blksize = 4096, .st_blocks = (blkcnt_t)((a[SIZE] + 511) / 512),
        .st_atime = (time_t)a[MODIFIED], .st_mtime = (time_t)a[MODIFIED], .st_ctime = (time_t)a[MODIFIED],
    };
}

static struct fuse_entry_param entry(const uint64_t *a) {
    return (struct fuse_entry_param){
        .ino = a[ID], .attr = attributes(a), .entry_timeout = ttl, .attr_timeout = ttl
    };
}

static double monotonic_seconds(void) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return now.tv_sec + now.tv_nsec * 1e-9;
}

// A fresh lookup can observe a new commit before an older directory stream
// resumes. That stream still owns its names, but must not reinstall the old
// inodes in the kernel. A new listing can revalidate identical packed bytes.
static void invalidate_listing(struct inode *dir) {
    pthread_mutex_lock(&mutex);
    if (dir->current) dir->current->expires = 0;
    struct publication *last = &recent[dir->attr[ID] % RECENT];
    if (last->directory == dir->attr[ID]) last->expires = 0;
    pthread_mutex_unlock(&mutex);
}

static void fs_lookup(fuse_req_t req, fuse_ino_t parent, const char *name) {
    struct inode *dir = borrow(parent);
    if (!dir) { fuse_reply_err(req, ESTALE); return; }
    uint64_t attrs[ATTRS];
    // Internal paths may hex-encode a Git component with non-UTF-8 bytes.
    uint8_t buf[2 * PATH_MAX + 256];
    ghfs_set_reader(fuse_req_ctx(req)->pid);
    int n = ghfs_fuse_lookup(dir->data, dir->len, name, strlen(name), attrs, ATTRS, buf, sizeof(buf));
    invalidate_listing(dir);
    drop(parent, 1);
    if (n == -ENOENT) {
        struct fuse_entry_param absent = {.entry_timeout = ttl};
        fuse_reply_entry(req, &absent);
    } else if (n <= 0 || (size_t)n > sizeof(buf)) {
        fuse_reply_err(req, n < 0 ? -n : EIO);
    } else {
        struct fuse_entry_param child = entry(attrs);
        int rc = retain(attrs, buf, (size_t)n, INODE_MAX, &child);
        if (rc) fuse_reply_err(req, -rc);
        else if (fuse_reply_entry(req, &child)) drop(child.ino, 1);
    }
}

static void fs_getattr(fuse_req_t req, fuse_ino_t id, struct fuse_file_info *fi) {
    (void)fi;
    struct inode *node = borrow(id);
    if (!node) { fuse_reply_err(req, ESTALE); return; }
    struct stat st = attributes(node->attr);
    int rc = 0;
    if (S_ISDIR(st.st_mode)) {
        uint64_t attrs[ATTRS];
        ghfs_set_reader(fuse_req_ctx(req)->pid);
        rc = ghfs_fuse_lookup(node->data, node->len, "", 0, attrs, ATTRS, NULL, 0);
        invalidate_listing(node);
        if (!rc) {
            if (attrs[ID] != id) rc = -ESTALE;
            else st = attributes(attrs);
        }
    }
    drop(id, 1);
    if (rc) fuse_reply_err(req, -rc);
    else fuse_reply_attr(req, &st, ttl);
}

static void fs_open(fuse_req_t req, fuse_ino_t id, struct fuse_file_info *fi) {
    if ((fi->flags & O_ACCMODE) != O_RDONLY) { fuse_reply_err(req, EROFS); return; }
    struct inode *file = borrow(id);
    if (!file) { fuse_reply_err(req, ESTALE); return; }
    // Only immutable files reach open. Page cache and both mmap modes
    // can share these bytes across descriptors, including across ref changes.
    fi->keep_cache = 1;
    // No pending writes, even if the first close happens after unmount.
    fi->noflush = 1;
    fi->fh = (uintptr_t)file;
    if (fuse_reply_open(req, fi)) drop(id, 1);
}

#ifdef __GLIBC__
// A burst of downloads can leave several MiB free in each worker's arena.
// Return unused pages after a close, amortized over actual FUSE reads. Files
// served entirely by the kernel page cache add no work to the counter.
enum { TRIM_STEP = 16 << 20 };
static _Atomic uint64_t served;
#endif

static void fs_release(fuse_req_t req, fuse_ino_t id, struct fuse_file_info *fi) {
    (void)fi;
    drop(id, 1);
    fuse_reply_err(req, 0);
#ifdef __GLIBC__
    if (atomic_load_explicit(&served, memory_order_relaxed) >= TRIM_STEP &&
        atomic_exchange_explicit(&served, 0, memory_order_relaxed) >= TRIM_STEP)
        malloc_trim(0);
#endif
}

static void fs_read(fuse_req_t req, fuse_ino_t id, size_t size, off_t off, struct fuse_file_info *fi) {
    (void)id;
    if (off < 0) { fuse_reply_err(req, EINVAL); return; }
    const struct inode *file = (void *)(uintptr_t)fi->fh;
    char *out = malloc(size ? size : 1);
    if (!out) { fuse_reply_err(req, ENOMEM); return; }
    ghfs_set_reader(fuse_req_ctx(req)->pid);
    int rc = ghfs_fuse_read(file->data, file->len, (uint64_t)off, out, size);
    if (rc < 0) fuse_reply_err(req, -rc);
    else fuse_reply_buf(req, out, (size_t)rc);
    free(out);
#ifdef __GLIBC__
    if (rc > 0) atomic_fetch_add_explicit(&served, rc, memory_order_relaxed);
#endif
}

static void fs_readlink(fuse_req_t req, fuse_ino_t id) {
    struct inode *file = borrow(id);
    if (!file) { fuse_reply_err(req, ESTALE); return; }
    char out[PATH_MAX];
    ghfs_set_reader(fuse_req_ctx(req)->pid);
    int n = ghfs_fuse_read(file->data, file->len, 0, out, sizeof(out) - 1);
    drop(id, 1);
    if (n < 0) fuse_reply_err(req, -n);
    else { out[n] = 0; fuse_reply_readlink(req, out); }
}

// Return large listings to the OS on the last close. Retaining them in
// separate malloc arenas can leave the mount with more than a full budget
// of resident memory even after every directory stream has closed.
enum { MAP_LISTING = 64 << 10 };
static struct snapshot *new_view(size_t bytes) {
    if (bytes < MAP_LISTING) return malloc(bytes);
    void *p = mmap(NULL, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    return p == MAP_FAILED ? NULL : p;
}

// Only streams own snapshots. A refresh can install a new view while older
// readers finish paging over their original bytes. Caller holds mutex.
static void release_view(struct stream *s) {
    struct snapshot *p = s->view;
    s->view = NULL;
    if (!p || --p->refs) return;
    if (s->dir->current == p) s->dir->current = NULL;
    size_t bytes = sizeof(*p) + p->meta + p->len;
    stream_bytes -= bytes;
    if (bytes < MAP_LISTING) free(p);
    else munmap(p, bytes);
}

static void close_stream(struct stream *s) {
    pthread_mutex_lock(&mutex);
    if (s->next) s->next->prev = s->prev;
    if (s->prev) s->prev->next = s->next;
    else streams = s->next;
    release_view(s);
    stream_bytes -= sizeof(*s);
    pthread_mutex_unlock(&mutex);
    drop(s->dir->attr[ID], 1);
    pthread_mutex_destroy(&s->lock);
    free(s);
}

static void fs_opendir(fuse_req_t req, fuse_ino_t id, struct fuse_file_info *fi) {
    struct stream *s = calloc(1, sizeof(*s));
    if (!s) { fuse_reply_err(req, ENOMEM); return; }
    int error = pthread_mutex_init(&s->lock, NULL);
    if (error) { free(s); fuse_reply_err(req, error); return; }
    pthread_mutex_lock(&mutex);
    // Like an open file, the stream pins its own inode. The kernel can
    // forget names or replace a parent while later pages are still pending.
    s->dir = *find_node(id);
    if (!s->dir || stream_bytes + sizeof(*s) > STREAM_MAX) {
        error = s->dir ? ENOMEM : ESTALE;
        pthread_mutex_unlock(&mutex);
        pthread_mutex_destroy(&s->lock);
        free(s);
        fuse_reply_err(req, error);
        return;
    }
    s->dir->refs++;
    stream_bytes += sizeof(*s);
    s->next = streams;
    if (streams) streams->prev = s;
    streams = s;
    pthread_mutex_unlock(&mutex);
    fi->fh = (uintptr_t)s;
    if (fuse_reply_open(req, fi)) close_stream(s);
}

static void fs_releasedir(fuse_req_t req, fuse_ino_t id, struct fuse_file_info *fi) {
    (void)id;
    close_stream((void *)(uintptr_t)fi->fh);
    fuse_reply_err(req, 0);
}

int32_t ghfs_fuse_save(uint64_t ctx, const uint8_t *meta, size_t m, const uint8_t *data, size_t n,
                       uint64_t revision) {
    struct stream *s = (void *)(uintptr_t)ctx;
    pthread_mutex_lock(&mutex);
    struct snapshot *p = s->dir->current;
    if (p && p->meta == m && p->len == n && (!m || !memcmp(p->bytes, meta, m))
        && (!n || !memcmp(p->bytes + m, data, n))) {
        p->refs++;
        release_view(s);
    } else {
        release_view(s);
        size_t bytes = sizeof(*p) + m + n;
        if (bytes > STREAM_MAX - stream_bytes || !(p = new_view(bytes))) {
            pthread_mutex_unlock(&mutex);
            return -ENOMEM;
        }
        stream_bytes += bytes;
        p->refs = 1;
        p->meta = m;
        p->len = n;
        p->revision = revision;
        if (m) memcpy(p->bytes, meta, m);
        if (n) memcpy(p->bytes + m, data, n);
        s->dir->current = p;
    }
    double now = monotonic_seconds();
    p->expires = now + ttl;
    s->view = p;
    uint64_t id = s->dir->attr[ID];
    struct publication *last = &recent[id % RECENT];
    if (last->directory == id && last->revision != revision) last->expires = 0;
    s->names_only = last->directory == id && last->expires > now + ttl / 2;
    pthread_mutex_unlock(&mutex);
    return 0;
}

struct reply {
    fuse_req_t req;
    char *buf;
    size_t used, room, count;
    fuse_ino_t *held;
    double timeout;
};

int32_t ghfs_fuse_add(uint64_t ctx, const uint8_t *name, size_t n, const uint64_t *attrs, size_t count,
                      const uint8_t *handle, size_t len, uint64_t next) {
    struct reply *r = (void *)(uintptr_t)ctx;
    if (!n || n > NAME_MAX || count != ATTRS) return -EIO;
    char text[NAME_MAX + 1];
    memcpy(text, name, n);
    text[n] = 0;
    char *dest = r->buf + r->used;
    struct fuse_entry_param child = entry(attrs);
    size_t needed;
    if (r->held) {
        child.entry_timeout = child.attr_timeout = r->timeout;
        needed = fuse_add_direntry_plus(r->req, NULL, 0, text, &child, next);
        if (needed > r->room) return 1;
        // No lookup references for "." and "..". A zero nodeid also lets
        // Linux request an ordinary lookup if speculative entries fill RAM.
        int rc = len ? retain(attrs, handle, len, PLUS_MAX, &child) : -ENOMEM;
        if (rc == -ENOMEM) child.ino = 0;
        else if (rc) return rc;
        else r->held[r->count++] = child.ino;
        fuse_add_direntry_plus(r->req, dest, r->room, text, &child, next);
    } else {
        needed = fuse_add_direntry(r->req, dest, r->room, text, &child.attr, next);
        if (needed > r->room) return 1;
    }
    r->used += needed;
    r->room -= needed;
    return 0;
}

static void list(fuse_req_t req, fuse_ino_t id, size_t size, off_t off, struct fuse_file_info *fi, int plus) {
    if (off < 0) { fuse_reply_err(req, EINVAL); return; }
    struct stream *s = (void *)(uintptr_t)fi->fh;
    const struct inode *dir = s->dir;
    struct reply r = {.req = req, .buf = malloc(size), .room = size};
    if (plus) {
        // Reserve enough reference IDs to roll back an interrupted reply.
        struct fuse_entry_param dummy = {0};
        size_t min = fuse_add_direntry_plus(req, NULL, 0, "a", &dummy, 1);
        r.held = malloc((1 + size / min) * sizeof(*r.held));
    }
    int rc = !r.buf || (plus && !r.held) ? -ENOMEM : 0;
    pthread_mutex_lock(&s->lock);
    if (!rc && (!s->view || !off)) {
        ghfs_set_reader(fuse_req_ctx(req)->pid);
        rc = ghfs_fuse_snapshot(dir->data, dir->len, (uintptr_t)s);
    }
    const struct snapshot *p = s->view;
    if (!rc && plus && !s->names_only) {
        pthread_mutex_lock(&mutex);
        if (dir->current == p && p->expires > 0) {
            double remaining = p->expires - monotonic_seconds();
            if (remaining > 0) r.timeout = remaining;
        }
        pthread_mutex_unlock(&mutex);
    }
    // Keep the READDIRPLUS wire format even when returning only names.
    // A zero nodeid leaves valid or newer kernel dentries untouched.
    if (!rc) rc = ghfs_fuse_page((uintptr_t)&r, dir->data, dir->len,
                                 p->bytes, p->meta, p->bytes + p->meta, p->len, off, r.timeout > 0);
    // EOF is a hint that the client consumed this listing. Repeated
    // name-only listings never extend its deadline.
    if (!rc && !r.used && r.timeout > 0 && p->revision) {
        pthread_mutex_lock(&mutex);
        if (dir->current == p)
            recent[id % RECENT] = (struct publication){id, p->revision, p->expires};
        pthread_mutex_unlock(&mutex);
    }
    pthread_mutex_unlock(&s->lock);
    if (rc < 0) fuse_reply_err(req, -rc);
    else rc = fuse_reply_buf(req, r.buf, r.used);
    if (rc < 0) for (size_t i = 0; i < r.count; i++) drop(r.held[i], 1);
    free(r.held);
    free(r.buf);
}

static void fs_readdir(fuse_req_t req, fuse_ino_t id, size_t size, off_t off, struct fuse_file_info *fi) {
    list(req, id, size, off, fi, 0);
}

static void fs_readdirplus(fuse_req_t req, fuse_ino_t id, size_t size, off_t off, struct fuse_file_info *fi) {
    list(req, id, size, off, fi, 1);
}

static void fs_statfs(fuse_req_t req, fuse_ino_t id) {
    (void)id;
    uint64_t info[2];
    int rc = ghfs_fuse_capacity(info, 2);
    if (rc < 0) { fuse_reply_err(req, -rc); return; }
    struct statvfs st = { .f_bsize = 4096, .f_frsize = 4096, .f_namemax = NAME_MAX };
    st.f_blocks = info[0] / 4096;
    st.f_bavail = st.f_bfree = info[0] > info[1] ? (info[0] - info[1]) / 4096 : 0;
    fuse_reply_statfs(req, &st);
}

static const struct fuse_lowlevel_ops ops = {
    .init = fs_init,
    .lookup = fs_lookup, .forget = fs_forget, .forget_multi = fs_forget_multi,
    .getattr = fs_getattr, .open = fs_open, .read = fs_read, .release = fs_release,
    .readlink = fs_readlink, .opendir = fs_opendir, .readdir = fs_readdir,
    .readdirplus = fs_readdirplus, .releasedir = fs_releasedir, .statfs = fs_statfs
};

int32_t ghfs_mount(const uint8_t *path, size_t n) {
    char point[PATH_MAX], real[PATH_MAX];
    if (!n || n >= sizeof(point) || memchr(path, 0, n)) return EINVAL;
    memcpy(point, path, n);
    point[n] = 0;
    if (!realpath(point, real)) return errno;
    DIR *d = opendir(real);
    if (!d) return errno;
    errno = 0;
    struct dirent *de;
    while ((de = readdir(d))) {
        if (strcmp(de->d_name, ".") && strcmp(de->d_name, "..")) {
            closedir(d);
            return ENOTEMPTY;
        }
    }
    int error = errno;
    closedir(d);
    if (error) return error;
    char *argv[] = {"ghfs", "-o", "ro,nodev,nosuid,default_permissions,fsname=ghfs,subtype=ghfs", NULL};
    struct fuse_args args = FUSE_ARGS_INIT(3, argv);
    struct fuse_session *session = fuse_session_new(&args, &ops, sizeof(ops), NULL);
    fuse_opt_free_args(&args);
    if (!session) return EIO;
    struct fuse_loop_config *cfg = fuse_loop_cfg_create();
    if (!cfg) { fuse_session_destroy(session); return ENOMEM; }
    // Keep workers once started. Parallel searches repeatedly cross a
    // smaller idle limit, recreating threads and growing retained memory.
    enum { WORKERS = 8 };
    fuse_loop_cfg_set_max_threads(cfg, WORKERS);
    fuse_loop_cfg_set_idle_threads(cfg, WORKERS);
    uint64_t root[ATTRS] = {FUSE_ROOT_ID, S_IFDIR | 0500, 0, 0};
    error = -retain(root, "/", 1, INODE_MAX, NULL);
    if (!error && fuse_session_mount(session, real)) error = errno ? errno : EIO;
    if (!error) {
        if (fuse_set_signal_handlers(session)) {
            error = EIO;
        } else {
            set_active(session);
            int rc = fuse_session_loop_mt(session, cfg);
            set_active(NULL);
            if (rc && rc != SIGTERM && rc != SIGINT && rc != SIGHUP)
                error = rc < 0 ? -rc : EIO;
            fuse_remove_signal_handlers(session);
        }
        fuse_session_unmount(session);
    }
    fuse_loop_cfg_destroy(cfg);
    fuse_session_destroy(session);
    // The kernel may omit FORGET and RELEASEDIR when a mount is interrupted.
    while (streams) close_stream(streams);
    for (size_t i = 0; i < BUCKETS; i++) {
        while (table[i]) {
            struct inode *next = table[i]->next;
            free(table[i]);
            table[i] = next;
        }
    }
    inode_bytes = 0;
    memset(recent, 0, sizeof(recent));
    return error;
}

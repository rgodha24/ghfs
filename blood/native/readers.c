// One slot per mount worker. Combine scattered reads before making any
// claims, or combine independently reserved scan windows after making all
// claims. Never mix these two groups. Blood chooses all object IDs.
#ifdef __APPLE__
#define _DARWIN_C_SOURCE
#else
#define _POSIX_C_SOURCE 200809L
#endif
#include <pthread.h>
#include <stdint.h>
#include <string.h>
#include <time.h>

enum { WORKERS = 8, ID_BYTES = 40, MAX_WANTS = 256, MAX_BYTES = 1 << 20 };
struct group {
    uint8_t repo[256], ids[MAX_WANTS * ID_BYTES];
    uint64_t sizes[MAX_WANTS], generation;
    size_t repo_len, count, bytes;
    int collecting, reserved;
};
static struct group groups[WORKERS];
static pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t ready = PTHREAD_COND_INITIALIZER;

static void append(struct group *g, const uint8_t *ids, const uint64_t *sizes, size_t count, size_t bytes) {
    memcpy(g->ids + g->count * ID_BYTES, ids, count * ID_BYTES);
    memcpy(g->sizes + g->count, sizes, count * sizeof(*sizes));
    g->count += count;
    g->bytes += bytes;
}

// The leader gets a positive slot and calls ghfs_complete on every exit.
// Followers return zero after publication, then retry their own cache lookup.
// Only scattered requests may duplicate an ID. Each scan already owns every
// stripe it submits. The leader never acquires another stripe for the group.
extern int ghfs_parallel_nfs(void);
static int32_t combine(const uint8_t *repo, size_t nr, const uint8_t *ids, const uint64_t *sizes,
                       size_t count, int reserved, uint8_t *out, uint64_t *lens) {
    size_t limit = reserved ? MAX_WANTS : WORKERS;
    size_t bytes = 0;
    for (size_t i = 0; i < count; ++i) {
        if (sizes[i] > MAX_BYTES - bytes) return -1;
        bytes += sizes[i];
    }
    pthread_mutex_lock(&mutex);
    struct group *free_slot = NULL, *waiting = NULL;
    int nfs = ghfs_parallel_nfs();
    int busy = nfs, duplicate = 0, first_reads = 0;
    for (size_t i = 0; i < WORKERS; ++i) {
        struct group *g = &groups[i];
        if (!g->count) {
            free_slot = g;
            continue;
        }
        // Do not hold up a scanner that has already received its first
        // file while other tasks are still fetching their first files.
        if (reserved && !g->reserved && nr > g->repo_len && repo[g->repo_len] == '/' &&
            !memcmp(repo, g->repo, g->repo_len)) first_reads = 1;
        if (reserved != g->reserved || nr != g->repo_len || memcmp(repo, g->repo, nr)) continue;
        busy = 1;
        if (!reserved) {
            for (size_t j = 0; j < g->count; ++j) {
                if (!memcmp(g->ids + j * ID_BYTES, ids, ID_BYTES)) {
                    waiting = g;
                    duplicate = 1;
                    break;
                }
            }
            if (duplicate) break;
        }
        if (g->collecting && g->count + count <= limit && g->bytes + bytes <= MAX_BYTES)
            waiting = g;
    }
    if (waiting) {
        if (!duplicate) {
            append(waiting, ids, sizes, count, bytes);
            if (waiting->count == limit || waiting->bytes == MAX_BYTES) pthread_cond_broadcast(&ready);
        }
        uint64_t generation = waiting->generation;
        while (waiting->generation == generation) pthread_cond_wait(&ready, &mutex);
        pthread_mutex_unlock(&mutex);
        return 0;
    }
    if (!free_slot || (first_reads && !nfs)) {
        pthread_mutex_unlock(&mutex);
        return -1;
    }
    struct group *g = free_slot;
    memcpy(g->repo, repo, nr);
    g->repo_len = nr;
    g->reserved = reserved;
    append(g, ids, sizes, count, bytes);
    struct timespec deadline;
    if ((reserved || busy) && clock_gettime(CLOCK_REALTIME, &deadline) == 0) {
        deadline.tv_nsec += (reserved || nfs) ? 1200000 : 1000000;
        if (deadline.tv_nsec >= 1000000000) {
            ++deadline.tv_sec;
            deadline.tv_nsec -= 1000000000;
        }
        g->collecting = 1;
        while (g->count < limit && g->bytes < MAX_BYTES &&
               !pthread_cond_timedwait(&ready, &mutex, &deadline)) {}
        g->collecting = 0;
    }
    lens[0] = g->count;
    memcpy(lens + 1, g->sizes, g->count * sizeof(*lens));
    memcpy(out, g->ids, g->count * ID_BYTES);
    pthread_mutex_unlock(&mutex);
    return (int32_t)(g - groups) + 1;
}

int32_t ghfs_collect(const uint8_t *repo, size_t nr, const uint8_t *id, size_t ni,
                     uint64_t size, uint8_t *out, size_t cap, uint64_t *lens, size_t n) {
    if (!nr || nr > sizeof(groups[0].repo) || ni != ID_BYTES ||
        cap < WORKERS * ID_BYTES || n < WORKERS + 1) return 0;
    int32_t slot = combine(repo, nr, id, &size, 1, 0, out, lens);
    return slot < 0 ? 0 : slot;
}

// A negative result leaves the input untouched for a stand-alone transfer.
int32_t ghfs_gather(const uint8_t *repo, size_t nr, uint8_t *ids, size_t cap, uint64_t *lens, size_t n) {
    if (!nr || nr > sizeof(groups[0].repo) || cap < MAX_WANTS * ID_BYTES ||
        n < MAX_WANTS + 1 || !lens[0] || lens[0] > MAX_WANTS) return -1;
    return combine(repo, nr, ids, lens + 1, lens[0], 1, ids, lens);
}

void ghfs_complete(int32_t slot) {
    if (slot <= 0 || slot > WORKERS) return;
    pthread_mutex_lock(&mutex);
    struct group *g = &groups[slot - 1];
    g->count = g->bytes = 0;
    ++g->generation;
    pthread_cond_broadcast(&ready);
    pthread_mutex_unlock(&mutex);
}

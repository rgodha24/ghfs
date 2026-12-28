// POSIX locking, bounded background threads and process configuration. The
// Blood caller decides which cache key to lock and when an entry is stale.
#ifdef __APPLE__
#define _DARWIN_C_SOURCE
#else
#define _POSIX_C_SOURCE 200809L
#endif
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdint.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

enum { GROUPS = 128, STRIPES = 1 << 20, NETWORK_FIRST = 1024, BACKGROUND = 2 };
static int lock_fd = -1, offline, mounted, no_rest;
static uint64_t ttl;
// A scan can reserve 256 unrelated keys. A 128 KiB bitmap keeps false
// collisions rare without allocating one mutex per lock file offset.
static uint64_t local_bits[STRIPES / 64];
static struct stripe_group {
    pthread_mutex_t mutex;
    pthread_cond_t changed;
} groups[GROUPS];
static pthread_once_t groups_once = PTHREAD_ONCE_INIT;
static int groups_error;
extern int ghfs_mount_stopped(void);
extern void ghfs_db_on_cancel(int (*check)(void));

static void init_groups(void) {
    for (int i = 0; i < GROUPS; ++i) {
        groups_error = pthread_mutex_init(&groups[i].mutex, NULL);
        if (groups_error) return;
        groups_error = pthread_cond_init(&groups[i].changed, NULL);
        if (groups_error) return;
    }
}

// Called before starting workers. Native tests can switch cache roots
// between runs in the same process, retaining the process-local locks.
int32_t ghfs_init(const uint8_t *path, size_t n, uint64_t seconds,
                  int32_t is_offline, int32_t is_mount, int32_t disable_rest) {
    char root[4096];
    if (!n || n >= sizeof(root) || memchr(path, 0, n)) return EINVAL;
    pthread_once(&groups_once, init_groups);
    if (groups_error) return groups_error;
    memcpy(root, path, n);
    root[n] = '\0';
    // Open the private version directory without following a final symlink.
    if (mkdir(root, 0700) && errno != EEXIST) return errno;
    int dir = open(root, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (dir < 0) return errno;
    struct stat st;
    int error = fstat(dir, &st) ? errno : 0;
    if (!error && (st.st_uid != geteuid() || (st.st_mode & 0077))) error = EACCES;
    int fd = -1;
    if (!error) {
        const int flags = O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW;
        fd = openat(dir, "locks", flags, 0600);
        // On macOS, concurrent O_CREAT callers can get ENOENT when another
        // process wins the first open. Retry once against the same directory.
        if (fd < 0 && errno == ENOENT) fd = openat(dir, "locks", flags, 0600);
        if (fd < 0) error = errno;
    }
    close(dir);
    if (error) return error;
    if (lock_fd >= 0) close(lock_fd);
    lock_fd = fd;
    ttl = seconds;
    offline = is_offline;
    mounted = is_mount;
    no_rest = disable_rest;
    ghfs_db_on_cancel(mounted ? ghfs_mount_stopped : NULL);
    return 0;
}

uint64_t ghfs_now(void) { return (uint64_t)time(NULL); }
uint64_t ghfs_ttl(void) { return ttl; }
int32_t ghfs_offline(void) { return offline; }
int32_t ghfs_no_rest(void) { return no_rest; }
int32_t ghfs_mounted(void) { return mounted; }
int ghfs_cancelled(void) { return mounted && ghfs_mount_stopped(); }

// Bounded histories contain only ordinal positions and object IDs. A hash
// collision discards a hint. The directory page still supplies every want.
static pthread_mutex_t streams_mu = PTHREAD_MUTEX_INITIALIZER;
static uint64_t clock_ms(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts)) return 0;
    return (uint64_t)ts.tv_sec * 1000 + (uint64_t)ts.tv_nsec / 1000000;
}

static uint8_t tree_bucket(const uint8_t *tree) {
    uint8_t bucket = 0;
    for (size_t i = 0; i < 40; ++i) bucket = bucket * 33u + tree[i];
    return bucket;
}

// Large-file ranges and tag scans record their contiguous boundary.
struct history {
    uint8_t tree[40];
    uint64_t previous, last, then, now;
    int count;
};
static struct history streams[256];

int32_t ghfs_observe(const uint8_t *tree, size_t len, uint64_t start, uint64_t end,
                     uint64_t *out, size_t n) {
    if (!mounted || len != 40 || n != 4) return 0;
    pthread_mutex_lock(&streams_mu);
    uint64_t now = clock_ms();
    struct history *h = &streams[tree_bucket(tree)];
    if (memcmp(tree, h->tree, 40)) {
        h->count = 0;
        memcpy(h->tree, tree, 40);
    }
    int ready = h->count == 2 && now && now >= h->then;
    if (ready) {
        out[0] = h->previous;
        out[1] = h->last;
        out[2] = now - h->then;
        out[3] = 0;
    }
    if (start != end) {
        h->previous = start < end ? end - 1 : end + 1;
        h->then = now;
        h->count = 2;
    } else if (!h->count || h->last != start) {
        h->previous = h->last;
        h->then = h->now;
        if (h->count < 2) ++h->count;
    }
    h->last = end;
    h->now = now;
    pthread_mutex_unlock(&streams_mu);
    return ready;
}

// FUSE supplies the task ID of the requesting reader. NFS and kernel
// readahead can lack one. Require stronger evidence from those clients.
static _Thread_local int32_t reader;
static _Thread_local uint64_t source;
void ghfs_set_reader(int32_t id) { reader = id; source = (uint32_t)id; }
// The NFS server admits eight concurrent requests. Only overlapping
// small reads on one connection and snapshot can provide peer evidence.
// Ring wrap can lose a hint, but cannot prolong a finished request.
enum { TICKETS = 8 };
static _Thread_local uint64_t ticket;
static _Thread_local int collecting;
int ghfs_parallel_nfs(void) { return collecting; }
static uint64_t issued;
static struct active_read { uint64_t id, client, snapshot; } live[TICKETS];

void ghfs_set_nfs_client(uint64_t id) {
    collecting = 0;
    if (ticket) {
        pthread_mutex_lock(&streams_mu);
        if (live[ticket % TICKETS].id == ticket) live[ticket % TICKETS].id = 0;
        ticket = 0;
        pthread_mutex_unlock(&streams_mu);
    }
    source = id;
}

// A FUSE task or an NFS connection can dispatch lookups to different
// workers. Do not use a shared NFS connection as a file reader identity.
static struct {
    int32_t step, error;
    uint64_t task, at;
    size_t len;
    uint8_t owner[100];
} probe;

int32_t ghfs_probe_step(int32_t step, const uint8_t *owner, size_t n) {
    if (!source || n > sizeof(probe.owner)) return 0;
    pthread_mutex_lock(&streams_mu);
    uint64_t now = clock_ms();
    // Step four follows a Git reply. The other steps are local lookups.
    int match = step == 1 || (source == probe.task && step == probe.step + 1 &&
        now >= probe.at && now - probe.at <= (step == 4 ? 2000u : 25u) &&
        (step != 5 || (n == probe.len && !memcmp(probe.owner, owner, n))));
    if (match) {
        probe.task = source;
        probe.step = step;
        probe.error = 0;
        probe.at = now;
        probe.len = n;
        if (n) memcpy(probe.owner, owner, n);
    } else if (probe.task == source) probe.step = 0;
    pthread_mutex_unlock(&streams_mu);
    return match;
}

// A background lookup that failed may hand its errno to the requesting
// task once. The foreground lookup still decides whether to try REST.
int32_t ghfs_probe_error(const uint8_t *owner, size_t n, int32_t code) {
    int32_t result = 0;
    pthread_mutex_lock(&streams_mu);
    uint64_t now = clock_ms();
    if (probe.step == 5 && n == probe.len && !memcmp(probe.owner, owner, n) &&
        now >= probe.at && now - probe.at < 2000) {
        if (!source && code) probe.error = code;
        if (source == probe.task && !code) { result = probe.error; probe.step = 0; }
    }
    pthread_mutex_unlock(&streams_mu);
    return result;
}

static uint64_t listings, accesses;
enum { RECENT = 8, WALK_DEPTH = 9 };
struct listing {
    struct files *dir;
    uint64_t generation;
};
struct visit { uint64_t pos, time; int32_t reader; };
struct files {
    uint8_t tree[40], root[40], parent[40], distances[96];
    uint64_t snapshot, listed, listing, width, first, boundary, window, suffix, consumed, serial, ordinal;
    uint64_t walk_id, seen[2], seen_count, access;
    // Evidence from other leaves under this listing. Full walks and
    // the first sixteen confirmed reads have separate lifetimes.
    struct listing latest, previous, filter, broad;
    uint64_t broad_ms;
    uint64_t complete_listing, complete_ms, filter_time, filter_suffix;
    uint64_t filter_ticket;
    int32_t complete_step, filter_step;
    int32_t lister, reader, step;
    struct visit visits[RECENT];
};
// Parallel walks often keep several folders active. Let them share a
// bucket without resetting one another's history on every request.
enum { WAYS = 8 };
static struct files directories[256 / WAYS][WAYS];

static struct files *directory_history(const uint8_t *tree, uint64_t snapshot, int create) {
    struct files *set = directories[tree_bucket(tree) / WAYS];
    struct files *h = set;
    uint64_t oldest = UINT64_MAX;
    for (size_t i = 0; i < WAYS; ++i) {
        struct files *f = set + i;
        if (f->snapshot == snapshot && !memcmp(tree, f->tree, 40)) {
            // Following an active path keeps its branching parents in
            // the table without extending the lifetime of a listing.
            f->access = ++accesses;
            return f;
        }
        if (f->access < oldest) {
            oldest = f->access;
            h = f;
        }
    }
    if (!create) return NULL;
    memset(h, 0, sizeof(*h));
    h->snapshot = snapshot;
    h->access = ++accesses;
    memcpy(h->tree, tree, 40);
    return h;
}

// A child lookup after a recent enumeration can be a recursive walk.
// Unlike a file scan this hint only permits metadata, never blob reads.
int32_t ghfs_was_listed(const uint8_t *tree, size_t len, uint64_t snapshot) {
    if (!mounted || len != 40) return 0;
    pthread_mutex_lock(&streams_mu);
    struct files *h = directory_history(tree, snapshot, 0);
    uint64_t now = clock_ms();
    int listed = h && h->listed && now >= h->listed && now - h->listed <= 2000;
    pthread_mutex_unlock(&streams_mu);
    return listed;
}

// Slots have stable addresses, but both eviction and a new enumeration
// replace the generation. Check every link up to the original walk root.
// A missing or newly listed parent invalidates the entire old path.
static int walk_path(struct files *h, struct files **path) {
    for (int i = 0; i < WALK_DEPTH; ++i) {
        path[i] = h;
        if (h->listing == h->walk_id) return i + 1;
        struct files *p = directory_history(h->parent, h->snapshot, 0);
        if (!p || p->walk_id != h->walk_id || p->listing >= h->listing) break;
        h = p;
    }
    return 0;
}

static struct files *walk_root(struct files *h) {
    struct files *path[WALK_DEPTH];
    int n = walk_path(h, path);
    return n ? path[n - 1] : NULL;
}

static int current_listing(struct listing ref, struct files *root) {
    return root && ref.dir && ref.generation == ref.dir->listing && walk_root(ref.dir) == root;
}

// Distinct workers must independently follow the same non-adjacent
// filter from the edges of two leaves in a single recursive enumeration.
int32_t ghfs_matching_filter(const uint8_t *tree, size_t n, uint64_t snapshot,
                            uint64_t suffix, int32_t step, uint8_t *root, size_t cap) {
    if ((!reader && !ticket) || !suffix || n != 40 || cap != 40) return 0;
    pthread_mutex_lock(&streams_mu);
    uint64_t now = clock_ms();
    struct files *h = directory_history(tree, snapshot, 0);
    struct files *a[WALK_DEPTH], *b[WALK_DEPTH];
    int i = h && h->lister == reader ? walk_path(h, a) : 0;
    int matched = 0;
    if (i > 1 && now >= a[i - 1]->listed && now - a[i - 1]->listed <= 250) {
        struct files *r = a[i - 1];
        struct files *p = r->filter.dir;
        // A shared NFS socket is not a task. Its first matching read
        // must still be running when the second reaches the same gap.
        struct active_read other = live[r->filter_ticket % TICKETS];
        int peer = reader ? (p && p->lister != reader) :
            (other.id && other.id == r->filter_ticket && other.id != ticket && other.client == source);
        if (peer && p && p != h && p->listing == r->filter.generation &&
            now >= r->filter_time && now - r->filter_time <= 100 &&
            r->filter_suffix == suffix && r->filter_step == step) {
            int j = walk_path(p, b);
            struct files *common = NULL;
            while (i && j && a[i - 1] == b[j - 1]) {
                common = a[--i];
                --j;
            }
            // Leave at least one distinct branch on each side.
            if (common && i && j) {
                memcpy(root, common->tree, cap);
                matched = 1;
            }
        }
        r->filter = (struct listing){matched ? NULL : h, h->listing};
        r->filter_time = now;
        r->filter_suffix = suffix;
        r->filter_step = step;
        r->filter_ticket = ticket;
    }
    pthread_mutex_unlock(&streams_mu);
    return matched;
}

static void enter_child(struct files *, uint64_t, uint64_t);

void ghfs_mark_listed(const uint8_t *tree, size_t len, const uint8_t *parent, size_t n,
                      uint64_t snapshot, uint64_t width, uint64_t ordinal) {
    if (!mounted || len != 40) return;
    pthread_mutex_lock(&streams_mu);
    uint64_t now = clock_ms();
    uint8_t root[40];
    uint64_t walk_id = listings + 1;
    memcpy(root, tree, 40);
    // A shared walk ID requires an unbroken chain of recent listings.
    // Only a chain from one task can predict files in unlisted siblings.
    if (n == 40) {
        struct files *p = directory_history(parent, snapshot, 0);
        if (p && p->listed && now >= p->listed && now - p->listed <= 2000) {
            walk_id = p->walk_id;
            if (p->lister == reader) {
                memcpy(root, p->root, 40);
                enter_child(p, ordinal, now);
            }
        }
    }
    struct files *h = directory_history(tree, snapshot, 1);
    // A new enumeration starts a new walk. A second search can follow a
    // different filter while the kernel already has pages from the first.
    h->consumed = h->window = 0;
    memset(h->visits, 0, sizeof(h->visits));
    h->lister = reader;
    h->listed = now;
    h->listing = ++listings;
    h->walk_id = walk_id;
    h->seen[0] = h->seen[1] = h->seen_count = 0;
    h->latest.dir = h->previous.dir = h->filter.dir = h->broad.dir = NULL;
    h->width = width;
    h->ordinal = ordinal;
    memcpy(h->root, root, 40);
    if (n == 40) memcpy(h->parent, parent, 40);
    else memset(h->parent, 0, 40);
    if (reader && width > 96) {
        struct files *r = walk_root(h);
        if (r && r != h) {
            h->broad = r->broad;
            h->broad_ms = r->broad_ms;
        }
    }
    pthread_mutex_unlock(&streams_mu);
}

struct leaf_visit {
    struct listing latest, previous, parent;
    uint64_t serial, listing, time, suffix, last, penultimate, prefix;
    int32_t task, same_prefix;
};

// Keep one consumed window per reader. A serial number makes the hint
// single-use even if several listings and reads share one clock tick.
struct completion {
    struct listing latest, previous;
    uint64_t snapshot, time, count, suffix, listing, serial;
    int32_t reader, step, repeated, partial, siblings;
    uint8_t root[40], parent[40], tree[40];
};
static struct walk {
    struct completion last;
    struct leaf_visit leaf;
    uint64_t serial;
    struct files *previous;
    uint64_t listing;
    int32_t task;
} walks[64];

static struct walk *current_walk(void) {
    return &walks[(uint32_t)reader % 64];
}

// A large read or a link is outside the small-file scan stream.
void ghfs_break_scan(void) {
    pthread_mutex_lock(&streams_mu);
    struct walk *w = current_walk();
    ++w->serial;
    w->last.time = 0;
    w->previous = NULL;
    pthread_mutex_unlock(&streams_mu);
}

static void completed_window(struct walk *w, struct files *h, uint64_t now) {
    struct completion *c = &w->last;
    // For a broader prediction require two entirely
    // consumed batches in newly listed, distinct folders, same filter and
    // direction, separated by at most the first raw read of the next one.
    uint64_t span = w->serial - c->serial;
    int partial = h->consumed < h->window;
    int repeated = !partial && !c->partial && reader == c->reader &&
        c->time && now >= c->time && now - c->time <= 250 &&
        h->listing > c->listing && (span == h->window || span == h->window + 1) &&
        h->snapshot == c->snapshot && h->suffix == c->suffix && h->step == c->step &&
        !memcmp(h->root, c->root, 40) && memcmp(h->tree, c->tree, 40) &&
        current_listing(c->latest, walk_root(h));
    int siblings = repeated && !memcmp(h->parent, c->parent, 40);
    *c = (struct completion){.latest={h, h->listing}, .previous=c->latest,
                             .snapshot=h->snapshot, .time=now, .count=h->consumed, .partial=partial,
                             .suffix=h->suffix, .reader=reader, .step=h->step,
                             .listing=listings, .serial=w->serial, .repeated=repeated, .siblings=siblings};
    memcpy(c->root, h->root, 40);
    memcpy(c->parent, h->parent, 40);
    memcpy(c->tree, h->tree, 40);
}

// A depth-first search may pause halfway through a directory to enter a
// child. Require three consecutive reads from the parent's pack.
// The child must fall between the last matched file and the next expected
// file. Only the very next listing can use this shorter prefix.
static void enter_child(struct files *p, uint64_t ordinal, uint64_t now) {
    if (!reader || p->reader != reader || p->consumed < 3 ||
        p->consumed >= p->window || p->serial != current_walk()->serial ||
        now < p->visits[0].time || now - p->visits[0].time > 250) return;
    uint64_t a = p->distances[p->consumed - 1], b = p->distances[p->consumed];
    uint64_t offset = p->step > 0 ? ordinal - p->first : p->first - ordinal;
    if (a < offset && offset < b) {
        completed_window(current_walk(), p, now);
        p->consumed = 0;
    }
}

// Same layout as FileHistory in runtime.blood. Positions are newest first.
// The bit mask identifies which recent reads came from the calling task.
struct file_history {
    uint64_t count, same_reader, listed_ms, width, window, suffix;
    uint64_t prior_ms, prior_count, prior_suffix, repeated, listing;
    int32_t prior_step, step, parallel, sibling;
};

// NFS has no task ID. After two matching and fully consumed sibling
// walks, allow exactly one intervening file in the parent. The newly
// listed child must fall inside the next gap of that parent's scan.
static void sibling_walk(const struct walk *w, struct files *h, uint64_t now,
                         struct file_history *out, uint8_t *root) {
    const struct completion *c = &w->last;
    if (out->count || h->lister || !c->siblings || !c->suffix || c->reader ||
        h->width < 3 || h->width > 8 || h->listing != listings || h->listing != c->listing + 1 ||
        !c->time || now < c->time || now - c->time > 100 ||
        c->snapshot != h->snapshot || c->serial + 1 != w->serial ||
        memcmp(h->parent, c->parent, 40) || memcmp(h->root, c->root, 40) || !memcmp(h->tree, c->tree, 40)) return;
    struct files *r = walk_root(h);
    if (!current_listing(c->latest, r) || !current_listing(c->previous, r)) return;
    struct files *p = directory_history(c->parent, h->snapshot, 0);
    if (!p || p->consumed != 1 || p->serial != w->serial || p->suffix != c->suffix ||
        p->step != c->step || h->ordinal >= p->width) return;
    uint64_t gap = p->step > 0 ? h->ordinal - p->first : p->first - h->ordinal;
    if (!gap || gap >= p->distances[1]) return;
    out->prior_ms = now - c->time;
    out->prior_count = c->count;
    out->prior_suffix = c->suffix;
    out->prior_step = c->step;
    out->sibling = 1;
    memcpy(root, h->parent, 40);
}

// Within the same recursive walk, use the nearest shared branching
// directory instead of the whole search root. Pass through at most a
// handful of single-child directories, only if the task listed each.
static struct files *nearby_parent(struct files *h) {
    struct files *path[WALK_DEPTH];
    int n = walk_path(h, path);
    for (int i = 1; i < n && i <= 4; ++i) {
        struct files *p = path[i];
        if (p->lister != reader || memcmp(p->root, h->root, 40)) return NULL;
        if (p->width != 1 || !memcmp(p->tree, h->root, 40)) return p;
    }
    return NULL;
}

// A filtered walk may open just one file in each directory. Only link
// consecutive reads by the listing task, from three fresh folders of
// the same walk, with the same suffix but distinct filename endings.
int32_t ghfs_leaf_visit(const uint8_t *tree, size_t len, uint64_t snapshot, uint64_t suffix,
                        uint64_t name, uint64_t prefix, uint8_t *root, size_t n) {
    if (!reader || len != 40 || n != 40) return 0;
    pthread_mutex_lock(&streams_mu);
    int32_t match = 0;
    struct files *h = directory_history(tree, snapshot, 0);
    struct walk *w = current_walk();
    struct files *p = h && h->lister == reader && h->visits[0].reader == reader && h->serial == w->serial ?
        nearby_parent(h) : NULL;
    if (p) {
        struct leaf_visit *r = &w->leaf;
        uint64_t now = clock_ms();
        struct files *top = walk_root(p);
        // Listing a leaf or one of its ancestors a second time is not
        // evidence of a third, distinct leaf in the same enumeration.
        int same = r->task == reader && r->serial + 1 == w->serial &&
            h->listing > r->listing && now >= r->time && now - r->time <= 250 &&
            suffix == r->suffix && r->last != name && p == r->parent.dir &&
            p->listing == r->parent.generation && current_listing(r->latest, top);
        int shared = same && prefix && prefix == r->prefix;
        match = same && r->penultimate != name && !(shared && r->same_prefix) && current_listing(r->previous, top);
        if (match) memcpy(root, p->tree, 40);
        *r = (struct leaf_visit){.latest={h, h->listing}, .previous=same ? r->latest : (struct listing){0},
                                 .parent={p, p->listing}, .serial=w->serial, .listing=listings, .time=now,
                                 .suffix=suffix, .last=name, .penultimate=r->last,
                                 .prefix=prefix, .same_prefix=shared, .task=reader};
    }
    pthread_mutex_unlock(&streams_mu);
    return match;
}

// Parallel walkers can split a listing into disjoint slices. Count each
// actual read once. A participant that lists another directory after the
// entire group finishes can start a pack at its matching edge.
static void shared_walk(struct walk *w, struct files *h, uint64_t pos, uint64_t now, struct file_history *out, uint8_t *root) {
    if (!reader || h->width < 16 || h->width > 96 || pos >= h->width || out->listed_ms > 2000) {
        w->previous = NULL;
        return;
    }
    struct files *p = w->previous;
    if (!out->prior_count && !out->count && reader == h->lister &&
        p && w->task == reader && w->listing == p->listing &&
        p->snapshot == h->snapshot && p->walk_id == h->walk_id) {
        struct files *r = walk_root(h);
        if (r && h->listing > r->complete_listing && now >= r->complete_ms && now - r->complete_ms <= 250 &&
            (r->complete_step > 0 ? pos == 0 : pos + 1 == h->width) &&
            walk_root(p) == r && current_listing(r->latest, r)) {
            out->prior_ms = now - r->complete_ms;
            out->prior_count = r->latest.dir->width;
            out->prior_step = r->complete_step;
            if (h->width >= 32 && current_listing(r->previous, r)) {
                out->repeated = 1;
                memcpy(root, r->tree, 40);
            }
        }
    }
    uint64_t bit = (uint64_t)1 << (pos % 64);
    if (!(h->seen[pos / 64] & bit)) {
        h->seen[pos / 64] |= bit;
        ++h->seen_count;
        if (h->seen_count == 16 && h->window >= 8) {
            struct files *r = walk_root(h);
            if (r) {
                r->broad = (struct listing){h, h->listing};
                r->broad_ms = now;
            }
        }
        if (h->seen_count == h->width) {
            struct files *r = h->window >= 16 && !h->suffix ? walk_root(h) : NULL;
            if (r && r != h) {
                r->previous.dir = NULL;
                if (r->latest.dir != h && r->complete_step == h->step &&
                    now >= r->complete_ms && now - r->complete_ms <= 250) r->previous = r->latest;
                r->latest = (struct listing){h, h->listing};
                r->complete_step = h->step;
                r->complete_listing = listings;
                r->complete_ms = now;
            }
        }
    }
    w->previous = h;
    w->listing = h->listing;
    w->task = reader;
}

// Observing sixteen actual positions in a shorter listing can raise the
// initial object cap for a later directory in this same walk. Require
// the task that listed that directory and both current generations.
int32_t ghfs_wide_walk(const uint8_t *tree, size_t n, uint64_t snapshot, uint64_t listing) {
    if (!reader || n != 40) return 0;
    pthread_mutex_lock(&streams_mu);
    uint64_t now = clock_ms();
    struct files *h = directory_history(tree, snapshot, 0);
    struct files *r = h && h->listing == listing && h->lister == reader ? walk_root(h) : NULL;
    int ok = r && r != h && now >= h->broad_ms && now - h->broad_ms <= 250 && current_listing(h->broad, r);
    pthread_mutex_unlock(&streams_mu);
    return ok;
}

struct file_history ghfs_file_position(const uint8_t *tree, size_t len, uint64_t snapshot,
                                       uint64_t pos, uint64_t *recent, size_t n,
                                       uint8_t *root, size_t cap) {
    struct file_history out = { .listed_ms = UINT64_MAX, .prior_ms = UINT64_MAX };
    if (!mounted || len != 40 || n != RECENT || cap != 40) return out;
    if (pos == UINT64_MAX) { ghfs_break_scan(); return out; }
    pthread_mutex_lock(&streams_mu);
    uint64_t now = clock_ms();
    struct files *h = directory_history(tree, snapshot, 1);
    struct visit *v = h->visits;
    out.listing = h->listing;
    if (reader) out.width = h->width;
    // Only wait to gather a scan pack after distinct tasks have recently
    // read different directories in the same snapshot. This hint cannot
    // affect which files are selected for a pack.
    static uint64_t previous, when, folder, overlap;
    static int32_t task;
    int peer = 0;
    if (!reader && source && !ticket) {
        if (!++issued) ++issued;
        ticket = issued;
        for (int i = 0; i < TICKETS; ++i)
            if (live[i].id && live[i].client == source && live[i].snapshot == snapshot) peer = 1;
        live[ticket % TICKETS] = (struct active_read){ticket, source, snapshot};
    }
    static uint64_t client;
    if ((!reader && (!ticket || client != source)) || previous != snapshot || now < when || now - when > 100)
        overlap = 0;
    else if (peer || (reader && task && reader != task && folder != h->listing)) overlap = now;
    if (overlap && now >= overlap && now - overlap <= 100) out.parallel = ticket ? 2 : reader != 0;
    collecting = out.parallel == 2;
    client = source;
    previous = snapshot;
    when = now;
    folder = h->listing;
    task = reader;
    if (h->listed && now >= h->listed) out.listed_ms = now - h->listed;
    int tail = 0;
    for (size_t i = 0; i < RECENT; ++i) {
        if (!v[i].time || now < v[i].time || now - v[i].time > 2000) break;
        recent[i] = v[i].pos;
        if (reader && v[i].reader == reader) out.same_reader |= 1u << i;
        uint64_t gap = h->step > 0 ? h->boundary - v[i].pos : v[i].pos - h->boundary;
        if (gap < RECENT) tail += gap ? 1 : RECENT;
        ++out.count;
    }
    // A separate ls followed by one or two cat commands is common. Only
    // accept a pair if at least one reader actually listed this directory.
    // A longer cluster can still establish parallel demand independently.
    if (reader && out.count == 1 && reader != h->lister && v[0].reader != h->lister)
        out.listed_ms = UINT64_MAX;
    // Near a window boundary work can arrive out of order. A hit on its
    // last file or a cluster in the final eight confirms actual demand.
    uint64_t beyond = h->step > 0 ? pos - h->boundary : h->boundary - pos;
    if (h->window && beyond && beyond <= 96 && (tail >= RECENT ||
        (tail >= 3 && beyond <= RECENT && h->window >= 16))) {
        out.window = h->window;
        out.suffix = h->suffix;
        if (beyond <= RECENT && h->window >= 16) out.step = h->step;
    }
    struct walk *w = current_walk();
    struct completion *c = &w->last;
    if (c->reader == reader && c->time && now >= c->time && c->serial == w->serial &&
        (!c->partial || (h->listing == c->listing + 1 && !memcmp(h->parent, c->tree, 40))) &&
        snapshot == c->snapshot && reader == h->lister && !memcmp(h->root, c->root, 40) &&
        current_listing(c->latest, walk_root(h))) {
        // A depth-first walker can return to the directory it started
        // from. Peers may already have read other files in that parent.
        int repeated = c->repeated && current_listing(c->previous, walk_root(h));
        int returning = (reader || repeated) && !memcmp(tree, c->parent, 40) && out.listed_ms <= 2000;
        int entering = !out.count && h->listing > c->listing && memcmp(h->root, tree, 40);
        if ((entering || returning) && (reader || ((repeated || c->count >= 4) && now - c->time <= 100))) {
            out.prior_ms = now - c->time;
            out.prior_count = c->count;
            out.prior_suffix = c->suffix;
            out.repeated = repeated;
            out.prior_step = c->step;
            // An interrupted extension scan can carry the same suffix
            // into this child, but cannot predict files in its siblings.
            if ((reader || repeated) && !(c->partial && c->suffix)) memcpy(root, h->root, 40);
            if (reader && entering && out.repeated && c->count >= 3 && c->count <= 8 &&
                h->width >= 3 && h->width <= 8) {
                struct files *a = nearby_parent(c->latest.dir);
                if (a && a == nearby_parent(h)) memcpy(root, a->tree, 40);
            }
        }
    }
    if (!reader) sibling_walk(w, h, now, &out, root);
    shared_walk(w, h, pos, now, &out, root);
    if (h->serial != w->serial) h->consumed = 0;
    h->serial = ++w->serial;
    // Only the exact sequence of wanted ordinals can extend a recursive
    // walk. Fetching a pack or jumping to its last item is insufficient.
    if (h->consumed && pos != v[0].pos) {
        uint64_t d = h->distances[h->consumed];
        if (!out.count || reader != h->reader || snapshot != h->snapshot ||
            pos != (h->step > 0 ? h->first + d : h->first - d)) h->consumed = 0;
        else if (++h->consumed == h->window) {
            completed_window(w, h, now);
            h->consumed = 0;
        }
    }
    if (!out.count || v[0].pos != pos)
        memmove(v + 1, v, (RECENT - 1) * sizeof(*v));
    v[0] = (struct visit){pos, now, reader};
    pthread_mutex_unlock(&streams_mu);
    return out;
}

void ghfs_file_batch(const uint8_t *tree, size_t len, uint64_t snapshot, uint64_t listing, uint64_t first, uint64_t last,
                     const uint8_t *distances, size_t count, uint64_t suffix, int32_t complete) {
    if (!mounted || len != 40 || count < 2 || count > 96) return;
    pthread_mutex_lock(&streams_mu);
    struct files *h = directory_history(tree, snapshot, 0);
    // The listing may have changed while this pack was in flight.
    if (!h || h->listing != listing) {
        pthread_mutex_unlock(&streams_mu);
        return;
    }
    h->first = first;
    h->boundary = last;
    h->window = count;
    h->suffix = suffix;
    h->reader = reader;
    h->step = first < last ? 1 : -1;
    h->consumed = complete && h->listed && h->lister == reader && h->visits[0].pos == first &&
        h->visits[0].reader == reader && h->serial == current_walk()->serial;
    if (h->consumed) memcpy(h->distances, distances, count);
    pthread_mutex_unlock(&streams_mu);
}

// POSIX record locks belong to a process. Serialize local callers first,
// dropping the group mutex before waiting for a different process or I/O.
static int reserve_local(int id, int wait) {
    struct stripe_group *g = &groups[(id / 64) % GROUPS];
    uint64_t bit = UINT64_C(1) << (id % 64);
    int error = wait ? pthread_mutex_lock(&g->mutex) : pthread_mutex_trylock(&g->mutex);
    if (error) return error;
    while (local_bits[id / 64] & bit) {
        error = wait ? pthread_cond_wait(&g->changed, &g->mutex) : EBUSY;
        if (error) break;
    }
    if (!error) local_bits[id / 64] |= bit;
    pthread_mutex_unlock(&g->mutex);
    return error;
}

static void release_local(int id) {
    struct stripe_group *g = &groups[(id / 64) % GROUPS];
    pthread_mutex_lock(&g->mutex);
    local_bits[id / 64] &= ~(UINT64_C(1) << (id % 64));
    pthread_cond_broadcast(&g->changed);
    pthread_mutex_unlock(&g->mutex);
}

// Keep the existing network semaphore offsets clear of the wider key space.
static off_t key_offset(int id) {
    return id < NETWORK_FIRST ? id : id + NETWORK_FIRST;
}

static int32_t take_slot(int id, int wait) {
    int error = reserve_local(id, wait);
    if (error) return -error;
    struct flock lk = {.l_type=F_WRLCK, .l_whence=SEEK_SET, .l_start=key_offset(id), .l_len=1};
    for (;;) {
        if (ghfs_cancelled()) {
            release_local(id);
            return -EINTR;
        }
        if (fcntl(lock_fd, (mounted || !wait) ? F_SETLK : F_SETLKW, &lk) >= 0) break;
        if (errno == EINTR) continue;
        if (!wait && (errno == EAGAIN || errno == EACCES)) {
            release_local(id);
            return -EBUSY;
        }
        // A different CLI process may be stalled in the middle of a fetch.
        // Its lock must not prevent a clean unmount.
        if (mounted && (errno == EAGAIN || errno == EACCES)) {
            const struct timespec delay = { .tv_nsec = 10000000 };
            nanosleep(&delay, NULL);
            continue;
        }
        error = errno;
        release_local(id);
        return -error;
    }
    return id;
}

static int stripe_id(const uint8_t *key, size_t len) {
    uint32_t h = 2166136261u;
    for (size_t i = 0; i < len; i++) h = (h ^ key[i]) * 16777619u;
    return (int)(h % STRIPES);
}

int32_t ghfs_acquire(const uint8_t *key, size_t len) {
    return take_slot(stripe_id(key, len), 1);
}

// Multiple keys in a pack can hash to the same stripe. Return zero if
// this request already holds it, slot + 1 on acquisition, or -errno.
int32_t ghfs_try_acquire(const uint8_t *key, size_t len, const int32_t *held, size_t count) {
    int id = stripe_id(key, len);
    for (size_t i = 0; i < count; i++)
        if (held[i] == id) return 0;
    int slot = take_slot(id, 0);
    return slot < 0 ? slot : slot + 1;
}

void ghfs_release(int32_t id) {
    struct flock lk = {.l_type=F_UNLCK, .l_whence=SEEK_SET, .l_start=key_offset(id), .l_len=1};
    while (fcntl(lock_fd, F_SETLK, &lk) < 0 && errno == EINTR) {}
    release_local(id);
}

// A process can own a slot only once. http.c serializes local users of
// each slot, and the kernel automatically releases these on process exit.
int ghfs_network_lock(unsigned slot, int acquire) {
    struct flock lk = {
        .l_type = acquire ? F_WRLCK : F_UNLCK, .l_whence = SEEK_SET,
        .l_start = NETWORK_FIRST + slot, .l_len = 1
    };
    while (fcntl(lock_fd, F_SETLK, &lk) < 0) {
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EACCES) return EBUSY;
        return errno;
    }
    return 0;
}

extern void ghfs_revalidate(const uint8_t *, size_t, const uint8_t *, size_t, int32_t);
struct refresh {
    uint8_t repo[256], selector[256];
    size_t nr, ns;
    int32_t probe;
};
static struct refresh jobs[BACKGROUND];
static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t done = PTHREAD_COND_INITIALIZER;

static void *refresh(void *arg) {
    struct refresh *r = arg;
    ghfs_revalidate(r->repo, r->nr, r->selector, r->ns, r->probe);
    pthread_mutex_lock(&mu);
    r->nr = 0;
    pthread_cond_signal(&done);
    pthread_mutex_unlock(&mu);
    return NULL;
}

int32_t ghfs_enqueue(const uint8_t *repo, size_t nr, const uint8_t *selector, size_t ns, int32_t probe) {
    if (!mounted || !nr || nr > sizeof(jobs[0].repo) || ns > sizeof(jobs[0].selector))
        return 0;
    pthread_mutex_lock(&mu);
    struct refresh *slot = NULL;
    for (int i = 0; i < BACKGROUND; ++i) {
        struct refresh *job = &jobs[i];
        if (!job->nr) slot = job;
        if (job->nr == nr && job->ns == ns && !memcmp(job->repo, repo, nr) &&
            !memcmp(job->selector, selector, ns)) {
            pthread_mutex_unlock(&mu);
            return 1;
        }
    }
    // An overloaded mount may defer a stale refresh until the next lookup.
    if (slot) {
        slot->nr = nr;
        slot->ns = ns;
        slot->probe = probe;
        memcpy(slot->repo, repo, nr);
        memcpy(slot->selector, selector, ns);
        pthread_t th;
        if (pthread_create(&th, NULL, refresh, slot)) slot->nr = 0;
        else pthread_detach(th);
    }
    pthread_mutex_unlock(&mu);
    return 1;
}

void ghfs_drain(void) {
    pthread_mutex_lock(&mu);
    for (int i = 0; i < BACKGROUND; ++i)
        while (jobs[i].nr) pthread_cond_wait(&done, &mu);
    pthread_mutex_unlock(&mu);
}

// Shared scratch space for the NFS workers. Blood computes every key and
// handles a miss. Keeping a fixed number of byte slots bounds resident memory.
#include <pthread.h>
#include <stdint.h>
#include <string.h>

enum { SETS = 1024, WAYS = 4, VALUE_LIMIT = 1024 };
struct slot {
    uint8_t key[16];
    uint16_t len, index;
    uint64_t stamp;
};

// Hash only the compact directory. Assign payloads consecutively under
// the same lock so a sparse mount faults in only the pages it needs.
// No slot is ever freed. Replacement reuses that slot's payload.
_Static_assert(SETS * WAYS <= UINT16_MAX && VALUE_LIMIT <= UINT16_MAX, "slot size");
static struct slot hot[SETS][WAYS];
static uint8_t payload[SETS * WAYS][VALUE_LIMIT];
static uint16_t assigned;
static uint64_t clock_hand;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;

static struct slot *find_slot(const uint8_t *key) {
    struct slot *set = hot[(key[0] * 256 + key[1]) % SETS];
    struct slot *oldest = set;
    for (size_t i = 0; i < WAYS; i++) {
        if (set[i].len && !memcmp(set[i].key, key, sizeof(set[i].key))) return &set[i];
        if (set[i].stamp < oldest->stamp) oldest = &set[i];
    }
    return oldest;
}

uint64_t ghfs_nfs_get(const uint8_t *key, size_t n, uint8_t *out, size_t cap) {
    if (n != 16) return 0;
    pthread_mutex_lock(&lock);
    struct slot *s = find_slot(key);
    size_t len = 0;
    if (s->len && s->len <= cap && !memcmp(s->key, key, n)) {
        len = s->len;
        memcpy(out, payload[s->index], len);
        s->stamp = ++clock_hand;
    }
    pthread_mutex_unlock(&lock);
    return len;
}

void ghfs_nfs_put(const uint8_t *key, size_t n, const uint8_t *value, size_t len) {
    if (n != 16 || !len || len > VALUE_LIMIT) return;
    pthread_mutex_lock(&lock);
    struct slot *s = find_slot(key);
    if (!s->len) s->index = assigned++;
    memcpy(s->key, key, n);
    memcpy(payload[s->index], value, len);
    s->len = (uint16_t)len;
    s->stamp = ++clock_hand;
    pthread_mutex_unlock(&lock);
}

#ifdef __APPLE__
// Only the socket record boundary and OS mount lifecycle live here. A fixed
// number of workers can answer out of order, even on a single TCP stream.
#include <arpa/inet.h>
#include <dispatch/dispatch.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <spawn.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/mount.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

enum { MAX_CLIENTS = 16, JOBS = 8, RECORD = 1 << 20, REPLY = RECORD + 256 };
extern uint64_t ghfs_rpc(const uint8_t *, size_t, uint8_t *, size_t, uint32_t, uint32_t, uint32_t);

extern void ghfs_set_nfs_client(uint64_t);

struct server {
    uint64_t next_source;
    int listener;
    atomic_bool done;
    pthread_mutex_t mutex;
    int sockets[MAX_CLIENTS];
    dispatch_semaphore_t slots;
    dispatch_group_t clients;
};

struct client {
    uint64_t source;
    struct server *server;
    int fd;
    pthread_mutex_t send_mutex, pending_mutex;
    dispatch_group_t calls;
    struct request *pending[JOBS];
};

struct request {
    struct client *client;
    unsigned slot;
    size_t len;
    uint8_t *data;
};

static int transfer(int fd, uint8_t *data, size_t len, int writing) {
    while (len) {
        ssize_t n = writing ? send(fd, data, len, 0) : recv(fd, data, len, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        data += n;
        len -= (size_t)n;
    }
    return 0;
}

// RFC 5531 record marking. Bound both bytes and the fragment count.
static struct request *read_call(struct client *c) {
    struct request *req = calloc(1, sizeof(*req));
    if (!req) return NULL;
    req->client = c;
    for (unsigned i = 0; i < 64; i++) {
        uint32_t header;
        if (transfer(c->fd, (uint8_t *)&header, 4, 0)) break;
        header = ntohl(header);
        size_t n = header & 0x7fffffff;
        if (n > RECORD - req->len) break;
        if (n) {
            uint8_t *p = realloc(req->data, req->len + n);
            if (!p) break;
            req->data = p;
            if (transfer(c->fd, p + req->len, n, 0)) break;
            req->len += n;
        }
        if (header >> 31) {
            if (req->len < 4) break;
            return req;
        }
    }
    free(req->data);
    free(req);
    return NULL;
}

static void answer(void *arg) {
    struct request *req = arg;
    struct client *c = req->client;
    uint8_t *buf = malloc(4 + REPLY);
    if (!buf) {
        shutdown(c->fd, SHUT_RDWR);
    } else {
        ghfs_set_nfs_client(c->source);
        size_t n = ghfs_rpc(req->data, req->len, buf + 4, REPLY, getuid(), getgid(), (uint32_t)time(NULL));
        ghfs_set_nfs_client(0);
        if (n && n <= REPLY) {
            uint32_t header = htonl(0x80000000u | (uint32_t)n);
            memcpy(buf, &header, 4);
            pthread_mutex_lock(&c->send_mutex);
            if (transfer(c->fd, buf, 4 + n, 1)) shutdown(c->fd, SHUT_RDWR);
            pthread_mutex_unlock(&c->send_mutex);
        }
        free(buf);
    }
    pthread_mutex_lock(&c->pending_mutex);
    c->pending[req->slot] = NULL;
    pthread_mutex_unlock(&c->pending_mutex);
    free(req->data);
    free(req);
    dispatch_semaphore_signal(c->server->slots);
}

static dispatch_queue_t workers(void) {
    return dispatch_get_global_queue(DISPATCH_QUEUE_PRIORITY_DEFAULT, 0);
}

static void connection(void *arg) {
    struct client *c = arg;
    struct server *s = c->server;
    while (!atomic_load(&s->done)) {
        struct request *req = read_call(c);
        if (!req) break;
        dispatch_semaphore_wait(s->slots, DISPATCH_TIME_FOREVER);
        if (atomic_load(&s->done)) {
            free(req->data);
            free(req);
            dispatch_semaphore_signal(s->slots);
            break;
        }
        // Ignore a retransmission while the same xid is already running.
        unsigned slot = JOBS;
        pthread_mutex_lock(&c->pending_mutex);
        for (unsigned i = 0; i < JOBS; i++) {
            if (!c->pending[i]) slot = i;
            else if (!memcmp(c->pending[i]->data, req->data, 4)) { slot = JOBS; break; }
        }
        if (slot < JOBS) {
            req->slot = slot;
            c->pending[slot] = req;
        }
        pthread_mutex_unlock(&c->pending_mutex);
        if (slot == JOBS) {
            free(req->data);
            free(req);
            dispatch_semaphore_signal(s->slots);
            continue;
        }
        dispatch_group_async_f(c->calls, workers(), req, answer);
    }
    dispatch_group_wait(c->calls, DISPATCH_TIME_FOREVER);
    dispatch_release(c->calls);
    pthread_mutex_destroy(&c->pending_mutex);
    pthread_mutex_destroy(&c->send_mutex);
    pthread_mutex_lock(&s->mutex);
    for (size_t i = 0; i < MAX_CLIENTS; i++) {
        if (s->sockets[i] == c->fd) s->sockets[i] = -1;
    }
    close(c->fd);
    pthread_mutex_unlock(&s->mutex);
    free(c);
}

static void *serve(void *arg) {
    struct server *s = arg;
    struct pollfd p = { .fd = s->listener, .events = POLLIN };
    while (!atomic_load(&s->done)) {
        if (poll(&p, 1, 250) <= 0) continue;
        int fd = accept(s->listener, NULL, NULL);
        if (fd < 0) continue;
        fcntl(fd, F_SETFD, FD_CLOEXEC);
        fcntl(fd, F_SETFL, 0);
        int one = 1;
        struct timeval timeout = { .tv_sec = 10 };
        setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        struct client *c = calloc(1, sizeof(*c));
        if (!c) { close(fd); continue; }
        pthread_mutex_lock(&s->mutex);
        size_t i = 0;
        while (i < MAX_CLIENTS && s->sockets[i] != -1) i++;
        if (i < MAX_CLIENTS) s->sockets[i] = fd;
        pthread_mutex_unlock(&s->mutex);
        if (i == MAX_CLIENTS) { close(fd); free(c); continue; }
        c->source = ++s->next_source;
        c->server = s;
        c->fd = fd;
        c->calls = dispatch_group_create();
        pthread_mutex_init(&c->pending_mutex, NULL);
        pthread_mutex_init(&c->send_mutex, NULL);
        dispatch_group_async_f(s->clients, workers(), c, connection);
    }
    return NULL;
}

// Visible before unmount waits for pending NFS calls. Keep it latched
// through the subsequent drain of workers and background refreshes.
static atomic_bool stopping;
int ghfs_mount_stopped(void) { return atomic_load(&stopping); }
static void stop_mount(int sig) { (void)sig; atomic_store(&stopping, 1); }

// A service manager can signal just the parent during startup. The helper
// must be reaped before the loopback listener goes away. Never signal its
// process group, which can include the caller's shell.
static int wait_mount(pid_t pid) {
    unsigned grace = 0;
    for (;;) {
        int status;
        pid_t done = waitpid(pid, &status, WNOHANG);
        if (done == pid) return WIFEXITED(status) && !WEXITSTATUS(status) ? 0 : EIO;
        if (done < 0) {
            if (errno == EINTR) continue;
            return errno;
        }
        if (ghfs_mount_stopped()) {
            if (!grace) kill(pid, SIGTERM);
            else if (grace == 20) kill(pid, SIGKILL);
            ++grace;
        }
        poll(NULL, 0, 50);
    }
}

static int run_mount(const char *target, uint16_t port) {
    char options[256];
    snprintf(options, sizeof(options),
             "rdonly,nobrowse,nodev,nosuid,locallocks,vers=3,tcp,port=%u,mountport=%u,"
             "soft,intr,dumbtimer,timeo=300,retrans=10,"
             "acdirmin=1,acdirmax=5,acregmin=30,acregmax=3600", port, port);
    char *argv[] = { "/sbin/mount_nfs", "-o", options, "127.0.0.1:/", (char *)target, NULL };
    char *env[] = { "PATH=/usr/bin:/bin:/usr/sbin:/sbin", NULL };
    pid_t pid;
    int err = posix_spawn(&pid, argv[0], NULL, NULL, argv, env);
    return err ? err : wait_mount(pid);
}

// Check the mount table without issuing a potentially blocking stat on NFS.
static int mount_id(const char *target, fsid_t *id, int require_local) {
    struct statfs *mounts;
    int n = getmntinfo(&mounts, MNT_NOWAIT);
    if (n <= 0) return -1;
    for (int i = 0; i < n; i++) {
        if (!strcmp(mounts[i].f_mntonname, target)) {
            if (require_local && (strcmp(mounts[i].f_fstypename, "nfs") ||
                                  strcmp(mounts[i].f_mntfromname, "127.0.0.1:/"))) return 0;
            *id = mounts[i].f_fsid;
            return 1;
        }
    }
    return 0;
}

static int mount_loop(const char *target, uint16_t port) {
    struct sigaction action = { .sa_handler = stop_mount }, old_int, old_term;
    sigemptyset(&action.sa_mask);
    atomic_store(&stopping, 0);
    sigaction(SIGINT, &action, &old_int);
    sigaction(SIGTERM, &action, &old_term);
    int rc = run_mount(target, port);
    fsid_t mounted, current;
    // mount_nfs can finish attaching just before it is interrupted. Accept
    // only our loopback NFS source, including on the cancellation path.
    int cancelled = rc && ghfs_mount_stopped();
    int attached = 0;
    if (!rc || cancelled) {
        int found = -1;
        for (unsigned i = 0; i < 10; ++i) {
            found = mount_id(target, &mounted, 1);
            if (found == 1 || (found == 0 && cancelled)) break;
            poll(NULL, 0, 50);
        }
        attached = found == 1;
        rc = attached || (cancelled && found == 0) ? 0 : EIO;
    }
    while (attached) {
        int found = mount_id(target, &current, 1);
        if (found == 0 || (found == 1 && memcmp(&current, &mounted, sizeof(current)))) break;
        if (found == 1 && ghfs_mount_stopped()) {
            // A normal unmount can block past launchd's termination deadline
            // on a busy NFS client, leaving the next service without a mount.
            // We are stopping the server for this read-only filesystem.
            if (unmount(target, MNT_FORCE)) {
                int error = errno;
                found = mount_id(target, &current, 1);
                if (found < 0 || (found && !memcmp(&current, &mounted, sizeof(current)))) rc = error;
            }
            break;
        }
        poll(NULL, 0, 250);
    }
    atomic_store(&stopping, 1);
    sigaction(SIGINT, &old_int, NULL);
    sigaction(SIGTERM, &old_term, NULL);
    return rc;
}

int32_t ghfs_mount(const uint8_t *path, size_t len) {
    if (!len || len >= PATH_MAX || memchr(path, 0, len)) return EINVAL;
    char given[PATH_MAX], target[PATH_MAX];
    memcpy(given, path, len);
    given[len] = 0;
    if (!realpath(given, target)) return errno;
    fsid_t existing;
    int found = mount_id(target, &existing, 0);
    if (found) return found < 0 ? EIO : EBUSY;

    DIR *dir = opendir(target);
    if (!dir) return errno;
    int dir_error = 0;
    struct dirent *entry;
    errno = 0;
    while ((entry = readdir(dir))) {
        if (strcmp(entry->d_name, ".") && strcmp(entry->d_name, "..")) {
            dir_error = ENOTEMPTY;
            break;
        }
    }
    if (!dir_error) dir_error = errno;
    closedir(dir);
    if (dir_error) return dir_error;

    struct server s = { .mutex = PTHREAD_MUTEX_INITIALIZER };
    for (size_t i = 0; i < MAX_CLIENTS; i++) s.sockets[i] = -1;
    s.listener = socket(AF_INET, SOCK_STREAM, 0);
    if (s.listener < 0) return errno;
    fcntl(s.listener, F_SETFD, FD_CLOEXEC);
    fcntl(s.listener, F_SETFL, O_NONBLOCK);
    struct sockaddr_in addr = {
        .sin_len = sizeof(addr), .sin_family = AF_INET, .sin_addr.s_addr = htonl(INADDR_LOOPBACK)
    };
    socklen_t n = sizeof(addr);
    if (bind(s.listener, (struct sockaddr *)&addr, n) || listen(s.listener, MAX_CLIENTS) ||
        getsockname(s.listener, (struct sockaddr *)&addr, &n)) {
        int err = errno;
        close(s.listener);
        return err;
    }
    s.slots = dispatch_semaphore_create(JOBS);
    s.clients = dispatch_group_create();
    pthread_t thread;
    int rc = pthread_create(&thread, NULL, serve, &s);
    if (!rc) {
        rc = mount_loop(target, ntohs(addr.sin_port));
        atomic_store(&s.done, 1);
        pthread_join(thread, NULL);
        pthread_mutex_lock(&s.mutex);
        for (size_t i = 0; i < MAX_CLIENTS; i++) {
            if (s.sockets[i] >= 0) shutdown(s.sockets[i], SHUT_RDWR);
        }
        pthread_mutex_unlock(&s.mutex);
        dispatch_group_wait(s.clients, DISPATCH_TIME_FOREVER);
    }
    close(s.listener);
    dispatch_release(s.clients);
    dispatch_release(s.slots);
    pthread_mutex_destroy(&s.mutex);
    return rc;
}
#endif

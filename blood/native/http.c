// libcurl owns TLS, connection reuse and HTTP framing. Blood chooses the
// endpoint and supplies the exact response budget. No redirects are followed.
#ifdef __APPLE__
#define _DARWIN_C_SOURCE
#else
#define _DEFAULT_SOURCE
#endif
#include <curl/curl.h>
#include <errno.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/mman.h>
#include <time.h>

enum { TREE, RAW, BLOB, GIT_UPLOAD, RAW_SIZE, RAW_INITIAL };

static int raw_endpoint(int kind) {
    return kind == RAW || kind == RAW_SIZE || kind == RAW_INITIAL;
}

// Keep large temporary responses out of each worker's malloc arena. A
// mapping reserves the bounded response budget but faults in only the bytes
// actually received. Blood treats this allocation as an opaque owner.
enum { MAP_BODY = 64 << 10 };
typedef struct {
    size_t capacity;
    uint8_t bytes[];
} Body;

static void drop_body(Body *body) {
    if (!body) return;
    if (body->capacity < MAP_BODY) free(body);
    else munmap(body, sizeof(*body) + body->capacity);
}

typedef struct {
    Body *buffer;
    uint64_t length;
    uint64_t retry_at;
    int32_t status;  // HTTP status, or negative errno
    int32_t secondary;
    uint64_t reset_at;  // Usable REST budget observation, zero if unknown.
    uint64_t allowance;
    uint64_t remaining;
    uint64_t object_size;
    uint64_t repository_id;
} Download;

typedef struct {
    Download data;
    size_t budget;
    size_t limit;
    char expected_range[96];
    int range_headers;
    int size_headers;
    int head;
    int initial;
    int error_response;
    const char *git_suffix;
    int locations;
    uint64_t reset;
} Sink;

// One REST, two Git and four raw slots across all users of this cache.
// The same local slot also owns one warm libcurl handle between transfers.
enum { GIT_FIRST = 1, RAW_FIRST = 3, SLOTS = 7 };
extern int ghfs_network_lock(unsigned slot, int acquire);
static struct {
    int held;
    CURL *curl;
} connections[SLOTS];
static pthread_cond_t ready = PTHREAD_COND_INITIALIZER;
static pthread_once_t once = PTHREAD_ONCE_INIT;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static CURLcode init;
static uint64_t raw_wait_us, metadata_wait_us;

// Until the first raw response, estimate latency from Trees so concurrent
// initial misses can share a request. Exclude connection and queueing time.
uint64_t ghfs_raw_wait_us(void) {
    pthread_mutex_lock(&lock);
    uint64_t us = raw_wait_us ? raw_wait_us : metadata_wait_us;
    pthread_mutex_unlock(&lock);
    return us;
}

static void record_wait(CURL *curl, int raw) {
    curl_off_t start, first;
    if (curl_easy_getinfo(curl, CURLINFO_PRETRANSFER_TIME_T, &start) ||
        curl_easy_getinfo(curl, CURLINFO_STARTTRANSFER_TIME_T, &first) || first <= start) return;
    uint64_t us = (uint64_t)(first - start);
    if (us > 200000) us = 200000;
    pthread_mutex_lock(&lock);
    uint64_t *wait = raw ? &raw_wait_us : &metadata_wait_us;
    *wait = *wait ? (*wait * 3 + us) / 4 : us;
    pthread_mutex_unlock(&lock);
}

extern int ghfs_cancelled(void);

static int progress(void *ctx, curl_off_t total, curl_off_t downloaded,
                    curl_off_t upload, curl_off_t sent) {
    (void)ctx;
    (void)total;
    (void)downloaded;
    (void)upload;
    (void)sent;
    return ghfs_cancelled();
}

static void init_curl(void) {
    init = curl_global_init(CURL_GLOBAL_DEFAULT);
}

// Blood keeps the permit until it has recorded any cooldown. A condition
// variable wakes local waiters. If an independent process owns a slot,
// periodically check all slots so one slow transfer cannot block the rest.
int32_t ghfs_http_acquire(int32_t kind) {
    int raw = raw_endpoint(kind);
    int first = raw ? RAW_FIRST : kind == GIT_UPLOAD ? GIT_FIRST : 0;
    int end = raw ? SLOTS : kind == GIT_UPLOAD ? RAW_FIRST : GIT_FIRST;
    pthread_mutex_lock(&lock);
    for (;;) {
        if (ghfs_cancelled()) {
            pthread_mutex_unlock(&lock);
            return -EINTR;
        }
        int external = 0;
        for (int i = first; i < end; ++i) {
            if (connections[i].held) continue;
            int error = ghfs_network_lock(i, 1);
            if (error == EBUSY) {
                external = 1;
                continue;
            }
            if (!error) connections[i].held = 1;
            pthread_mutex_unlock(&lock);
            return error ? -error : i;
        }
        if (external) {
            pthread_mutex_unlock(&lock);
            const struct timespec delay = { .tv_nsec = 5000000 };
            nanosleep(&delay, NULL);
            pthread_mutex_lock(&lock);
        } else {
            int error = pthread_cond_wait(&ready, &lock);
            if (error) {
                pthread_mutex_unlock(&lock);
                return -error;
            }
        }
    }
}

void ghfs_http_release(int32_t slot) {
    pthread_mutex_lock(&lock);
    ghfs_network_lock(slot, 0);
    connections[slot].held = 0;
    pthread_cond_broadcast(&ready);
    pthread_mutex_unlock(&lock);
}

static Body *grow_body(Body *body, size_t len, size_t capacity, size_t limit) {
    Body *p;
    if (capacity < MAP_BODY) {
        p = realloc(body, sizeof(*p) + capacity);
        if (!p) return NULL;
    } else {
        capacity = limit;
        if (capacity > SIZE_MAX - sizeof(*p)) return NULL;
        p = mmap(NULL, sizeof(*p) + capacity, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (p == MAP_FAILED) return NULL;
        if (len) memcpy(p->bytes, body->bytes, len);
        drop_body(body);
    }
    p->capacity = capacity;
    return p;
}

static size_t receive(char *bytes, size_t width, size_t count, void *context) {
    Sink *s = context;
    size_t n = width * count;  // libcurl specifies width == 1
    size_t len = s->data.length;
    if (n > s->limit - len) {
        if (!s->error_response) {
            s->data.status = -EFBIG;
            return 0;
        }
        // Retain at most the first 4 KiB of an error. A short count stops
        // curl even when the server returns a very large error page.
        n = s->limit - len;
    }
    Body *body = s->data.buffer;
    if (n && (!body || len + n > body->capacity)) {
        size_t next = body ? body->capacity * 2 : 4096;
        // Raw/blob callers already validated the exact block size. Allocate
        // it once instead of growing and copying a buffer for each chunk.
        if (s->expected_range[0] && !s->error_response) next = s->limit;
        if (next < len + n) next = len + n;
        if (next > s->limit) next = s->limit;
        body = grow_body(body, len, next, s->limit);
        if (!body) {
            s->data.status = -ENOMEM;
            return 0;
        }
        s->data.buffer = body;
    }
    if (n) memcpy(body->bytes + len, bytes, n);
    s->data.length += n;
    return n;
}

// A Git-only cat can learn the file length and fetch its first block in one
// response. Derive the only acceptable range from the total after the slash.
// An unknown total, multi-range response or short non-terminal block fails.
static int initial_range(Sink *s, const char *value, size_t length) {
    const char *slash = memchr(value, '/', length);
    if (!slash || slash + 1 == value + length || length >= sizeof(s->expected_range)) return 0;
    uint64_t total = 0;
    for (const char *p = slash + 1; p < value + length; ++p) {
        if (*p < '0' || *p > '9') return 0;
        unsigned digit = (unsigned)(*p - '0');
        if (total > ((uint64_t)INT64_MAX - digit) / 10) return 0;
        total = 10 * total + digit;
    }
    if (!total) return 0;
    s->data.object_size = total;
    uint64_t last = (total < s->budget ? total : s->budget) - 1;
    snprintf(s->expected_range, sizeof(s->expected_range), "bytes 0-%" PRIu64 "/%" PRIu64, last, total);
    return 1;
}

// GitHub relocates /repos/OWNER/REPO requests to a stable numeric ID on
// transfer. Extract only that number, and only for the original resource.
// Never hand the server's URL back to curl, even for a same-host redirect.
static uint64_t moved_repository(const char *p, size_t n, const char *suffix) {
    static const char prefix[] = "https://api.github.com/repositories/";
    size_t i = sizeof(prefix) - 1;
    if (!suffix || n <= i || memcmp(p, prefix, i) || p[i] == '0') return 0;
    uint64_t id = 0;
    for (; i < n && p[i] >= '0' && p[i] <= '9'; ++i) {
        unsigned digit = (unsigned)(p[i] - '0');
        if (id > ((uint64_t)INT64_MAX - digit) / 10) return 0;
        id = id * 10 + digit;
    }
    return n - i == strlen(suffix) && !memcmp(p + i, suffix, n - i) ? id : 0;
}

static size_t header(char *line, size_t width, size_t count, void *context) {
    Sink *s = context;
    size_t n = width * count;
    if (n >= 9 && !memcmp(line, "HTTP/", 5)) {
        // Drop any intermediate proxy, auth challenge or 1xx headers.
        s->data.remaining = UINT64_MAX;
        s->data.allowance = 0;
        s->range_headers = s->size_headers = s->error_response = 0;
        s->reset = s->data.retry_at = s->data.length = 0;
        s->data.object_size = 0;
        s->data.repository_id = 0;
        s->locations = 0;
        if (s->initial) s->expected_range[0] = 0;
        s->limit = s->budget;
        char *space = memchr(line, ' ', n);
        if (space && space + 1 < line + n && space[1] >= '3' && space[1] <= '5') {
            s->error_response = 1;
            s->limit = 4096;
        }
        return n;
    }
    char *colon = memchr(line, ':', n);
    if (!colon) return n;
    size_t len = (size_t)(colon - line), first = len + 1, end = n;
    while (first < n && (line[first] == ' ' || line[first] == '\t')) ++first;
    while (end > first && strchr("\r\n\t ", line[end - 1])) --end;

#define IS(name) (len == sizeof(name) - 1 && !strncasecmp(line, name, len))
    if (IS("Location") && s->git_suffix && s->error_response) {
        s->data.repository_id = ++s->locations == 1
            ? moved_repository(line + first, end - first, s->git_suffix) : 0;
    } else if (IS("Content-Range") && !s->error_response) {
        if (s->initial && !initial_range(s, line + first, end - first)) return 0;
        if (end - first != strlen(s->expected_range) ||
            strncasecmp(line + first, s->expected_range, end - first)) {
            // Distinguish a rejected range from an unrelated transport error.
            if (!s->initial && s->expected_range[0]) s->data.status = -ERANGE;
            return 0;
        }
        ++s->range_headers;
    } else if (IS("Content-Encoding") && !s->error_response && (s->head || s->initial || s->expected_range[0])) {
        // A compressed representation has different lengths and offsets.
        if (end - first != 8 || strncasecmp(line + first, "identity", 8)) return 0;
    } else if (IS("Content-Length") && s->head && !s->error_response) {
        if (end == first || ++s->size_headers != 1) return 0;
        for (size_t i = first; i < end; ++i)
            if (line[i] < '0' || line[i] > '9') return 0;
    } else if (IS("X-RateLimit-Remaining") || IS("X-RateLimit-Limit") ||
               IS("X-RateLimit-Reset") || IS("Retry-After")) {
        // Values are either decimal seconds or an RFC HTTP date for Retry-After.
        char text[64];
        if (end == first || end - first >= sizeof(text)) return n;
        memcpy(text, line + first, end - first);
        text[end - first] = 0;
        if (strspn(text, "0123456789") == end - first && end - first <= 12) {
            uint64_t seconds = strtoull(text, NULL, 10);
            if (IS("X-RateLimit-Remaining")) s->data.remaining = seconds;
            if (IS("X-RateLimit-Limit")) s->data.allowance = seconds;
            if (IS("X-RateLimit-Reset")) s->reset = seconds;
            if (IS("Retry-After")) s->data.retry_at = time(NULL) + seconds;
        } else if (IS("Retry-After")) {
            time_t date = curl_getdate(text, NULL);
            if (date > 0) s->data.retry_at = (uint64_t)date;
        }
    }
#undef IS
    return n;
}

static const char *env(const char *key) {
    const char *value = getenv(key);
    return value && *value ? value : NULL;
}

// GitHub secondary limits sometimes have no Retry-After, with primary points
// still available. Inspect only the bounded error prefix, never log its body.
static int secondary_limit(const Download *response) {
    if (!response->buffer) return 0;
    const char *text = (const char *)response->buffer->bytes;
    for (size_t i = 0; i < response->length; ++i) {
        size_t left = response->length - i;
        if ((left >= 10 && !strncasecmp(text + i, "rate limit", 10)) ||
            (left >= 15 && !strncasecmp(text + i, "abuse detection", 15))) return 1;
    }
    return 0;
}

// Budget headers describe a request GitHub already counted. A local response
// size limit (or an interrupted body) does not refund it. Use the HTTP status
// here even when the caller must ultimately see a transfer error.
static void account_request(Sink *s, long status, int is_rest) {
    uint64_t now = (uint64_t)time(NULL);
    int exhausted = s->data.remaining == 0;
    int throttled = status == 429 || (status == 503 && s->data.retry_at) ||
        (status == 403 && (s->data.retry_at || secondary_limit(&s->data)));
    s->data.secondary = throttled && !exhausted && status != 503;
    if (exhausted || throttled) {
        // A reset timestamp alone does not imply primary exhaustion. A
        // secondary throttle can end long before the current primary window.
        if (exhausted && s->reset > s->data.retry_at) s->data.retry_at = s->reset;
        if (s->data.retry_at <= now) s->data.retry_at = now + 60;
    } else {
        s->data.retry_at = 0;
    }

    // Missing objects spend REST points too. Never turn a server-requested
    // pause or permission failure into a proactive switch to Git.
    int moved = (status == 301 || status == 308) && s->data.repository_id;
    if (is_rest && (status == 200 || status == 206 || status == 404 || status == 409 || status == 422 || moved)
        && s->data.remaining != UINT64_MAX && s->reset > now)
        s->data.reset_at = s->reset;
}

Download ghfs_http_request(int32_t slot, int32_t kind, const uint8_t *path, size_t path_len,
                           const uint8_t *post, size_t post_len,
                           uint64_t size, uint64_t offset, uint64_t limit) {
    if (ghfs_cancelled()) return (Download){ .status = -EINTR };
    int use_raw = raw_endpoint(kind);
    Sink sink = { .budget = limit, .limit = limit, .data.remaining = UINT64_MAX,
                  .head = kind == RAW_SIZE, .initial = kind == RAW_INITIAL };
    if (sink.initial && (size || offset || !limit)) return (Download){ .status = -EINVAL };
    const char *api = env("GHFS_API_URL");
    const char *base = use_raw ? env("GHFS_RAW_URL") : kind == GIT_UPLOAD ? env("GHFS_GIT_URL") : NULL;
    if (!base) base = api;
    // An explicitly configured origin never gets GH_TOKEN, including fallback requests.
    const char *token = NULL;
    if (!base) {
        base = use_raw ? "https://raw.githubusercontent.com" :
               kind == GIT_UPLOAD ? "https://github.com" : "https://api.github.com";
        token = env("GH_TOKEN");
        if (!token) token = env("GITHUB_TOKEN");
    }
    if (strncmp(base, "https://", 8) && strncmp(base, "http://", 7))
        return (Download){ .status = -EINVAL };
    size_t len = strlen(base);
    while (len && base[len - 1] == '/') --len;
    if (len > 4096 || !path_len || path_len > 16384 || path[0] != '/' ||
        memchr(path, 0, path_len)) return (Download){ .status = -EINVAL };
    char *url = malloc(len + path_len + 1);
    if (!url) return (Download){ .status = -ENOMEM };
    memcpy(url, base, len);
    memcpy(url + len, path, path_len);
    url[len + path_len] = 0;
    if ((kind == TREE || kind == BLOB) && !strncmp(url + len, "/repos/", 7)) {
        const char *repo = strchr(url + len + 7, '/');
        if (repo) sink.git_suffix = strchr(repo + 1, '/');
    }

    pthread_once(&once, init_curl);
    CURL *curl = connections[slot].curl;
    if (!curl && init == CURLE_OK) connections[slot].curl = curl = curl_easy_init();
    struct curl_slist *headers = NULL;
    CURLcode result = CURLE_FAILED_INIT;
    long status = 0;
    char range[64];
    if (!curl) {
        free(url);
        return (Download){ .status = init == CURLE_OK ? -ENOMEM : -EIO };
    }

#define SET(option, value) do { if (curl_easy_setopt(curl, CURLOPT_##option, value) != CURLE_OK) goto done; } while (0)
#define ADD(value) do { struct curl_slist *p = curl_slist_append(headers, value); if (!p) goto done; headers = p; } while (0)
    SET(URL, url);
    SET(USERAGENT, "ghfs-blood");
    SET(NOSIGNAL, 1L);
    SET(XFERINFOFUNCTION, progress);
    SET(NOPROGRESS, 0L);
    SET(CONNECTTIMEOUT, 10L);
    SET(TIMEOUT, 60L);
    SET(MAXCONNECTS, 1L);  // Each handle serves just one origin.
    SET(WRITEFUNCTION, receive);
    SET(WRITEDATA, &sink);
    SET(HEADERFUNCTION, header);
    SET(HEADERDATA, &sink);
    if (sink.head) SET(NOBODY, 1L);
    if (kind == TREE || kind == GIT_UPLOAD) {
        // Curl applies the response budget to decompressed bytes in receive().
        SET(ACCEPT_ENCODING, "");
    } else {
        ADD("Accept-Encoding: identity");
    }
    if (kind == GIT_UPLOAD) {
        ADD("Git-Protocol: version=2");
        ADD("Accept: application/x-git-upload-pack-result");
        ADD("Content-Type: application/x-git-upload-pack-request");
        SET(POSTFIELDSIZE_LARGE, (curl_off_t)post_len);
        SET(POSTFIELDS, (const char *)post);
    } else if (kind == BLOB) {
        ADD("Accept: application/vnd.github.raw+json");
    }
    if (token) {
        if (kind == GIT_UPLOAD) {
            SET(USERNAME, "x-access-token");
            SET(PASSWORD, token);
            SET(HTTPAUTH, CURLAUTH_BASIC);
        } else {
            if (strpbrk(token, "\r\n")) goto done;
            SET(XOAUTH2_BEARER, token);
            SET(HTTPAUTH, CURLAUTH_BEARER);
        }
    }
    if (sink.initial) {
        snprintf(range, sizeof(range), "0-%" PRIu64, limit - 1);
        SET(RANGE, range);
    } else if (size) {
        // Caller checked 0 < limit <= size - offset before entering C.
        snprintf(range, sizeof(range), "%" PRIu64 "-%" PRIu64, offset, offset + limit - 1);
        snprintf(sink.expected_range, sizeof(sink.expected_range), "bytes %s/%" PRIu64, range, size);
        if (limit < size) SET(RANGE, range);
    }
    SET(HTTPHEADER, headers);
    result = curl_easy_perform(curl);
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &status);
#undef SET
#undef ADD

done:
    if (status >= 200) account_request(&sink, status, slot == 0);
    else sink.data.retry_at = 0;
    if (result == CURLE_OK || (result == CURLE_WRITE_ERROR && status >= 300)) {
        sink.data.status = (int32_t)status;
        // Smart HTTP challenges anonymous requests for both private and
        // nonexistent repositories. Without credentials both are ENOENT.
        // An authenticated 401 must still reach the caller as EACCES.
        if (kind == GIT_UPLOAD && status == 401 && !token) sink.data.status = 404;
        if (status == 206 && ((!size && !sink.initial) || sink.range_headers != 1)) sink.data.status = -EIO;
        if (status == 200 && sink.initial) {
            if (sink.range_headers) sink.data.status = -EIO;
            else sink.data.object_size = sink.data.length;
        }
        if (status == 200 && size && limit < size) sink.data.status = -EIO;
        if (status == 200 && sink.head) {
            // HEAD carries the size only. There is no response buffer to copy.
            curl_off_t length;
            if (sink.size_headers != 1 ||
                curl_easy_getinfo(curl, CURLINFO_CONTENT_LENGTH_DOWNLOAD_T, &length) != CURLE_OK ||
                length < 0) sink.data.status = -EIO;
            else sink.data.length = (uint64_t)length;
        }
    } else {
        if (!sink.data.status)
            sink.data.status = result == CURLE_OPERATION_TIMEDOUT ? -ETIMEDOUT :
                               result == CURLE_ABORTED_BY_CALLBACK ? -EINTR : -EIO;
    }
    if (kind == RAW && sink.data.status == 200 && size <= 65536 && sink.data.length == size)
        record_wait(curl, 1);
    else if (kind == TREE && sink.data.status == 200)
        record_wait(curl, 0);
    curl_easy_reset(curl);  // Drop request pointers and retain the connection.
    curl_slist_free_all(headers);
    free(url);
    return sink.data;
}

int32_t ghfs_http_copy(const Download *data, uint64_t offset, uint8_t *out, size_t n) {
    if (!n) return 0;
    if (!data->buffer || data->length > data->buffer->capacity || offset > data->length ||
        n > data->length - offset) return -EIO;
    memcpy(out, data->buffer->bytes + offset, n);
    return 0;
}

void ghfs_http_finish(Download data) {
    drop_body(data.buffer);
}

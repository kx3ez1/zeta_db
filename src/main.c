#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <stdbool.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <signal.h>
#include <ucontext.h>
#include <errno.h>
#include <time.h>
#include <sys/sysinfo.h>
#include <sys/wait.h>
#include "engine.h"
#include "wal.h"
#include "cJSON.h"
#include "errors.h"
#include <limits.h>
#include <strings.h>
#include <ctype.h>

#define STACK_SIZE (64 * 1024)

#if defined(__SANITIZE_ADDRESS__) || __has_feature(address_sanitizer)
#define ASAN_ANNOTATE_FIBERS 1
extern void __sanitizer_start_switch_fiber(void **fake_stack_save, const void *stack_bottom, size_t stack_size);
extern void __sanitizer_finish_switch_fiber(void *fake_stack_save, const void **stack_bottom_save, size_t *stack_size_save);
#else
#define ASAN_ANNOTATE_FIBERS 0
#endif

typedef struct Coro {
    ucontext_t ctx;
    char stack[STACK_SIZE];
    int fd;
    bool active;
    bool in_ready_queue;
    struct Coro *next;
    struct Coro *global_next;
    struct Coro *global_prev;

    // Coro target function
    void (*fn)(void*);
    void *arg;

    // Connection deadlines (ms, CLOCK_MONOTONIC based)
    int64_t idle_deadline_ms; // no-activity timeout, refreshed on every read/write
    int64_t abs_deadline_ms;  // hard cap on total connection lifetime

    // ASan fiber tracking
    void *sched_fake_stack;
    void *coro_fake_stack;
} Coro;

static int64_t now_ms(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) return 0;
    return (int64_t)ts.tv_sec * 1000LL + ts.tv_nsec / 1000000LL;
}

static int64_t env_long(const char *name, int64_t default_val) {
    const char *val = getenv(name);
    if (!val || !*val) return default_val;
    char *end = NULL;
    errno = 0;
    long long parsed = strtoll(val, &end, 10);
    if (errno != 0 || end == val || *end != '\0' || parsed < 0) return default_val;
    return (int64_t)parsed;
}

// Connection timeout configuration (overridable via environment)
static int64_t idle_timeout_ms = 30000;  // IDLE_TIMEOUT_MS
static int64_t abs_timeout_ms = 600000;  // MAX_CONNECTION_MS

typedef struct {
    int fd;
    const char *headers;
    const char *path;
    const char *actual_key;
    const char *body;
    size_t body_already_read;
} RequestInfo;

static int max_allowed_coros = 4096;
static int active_coro_count = 0;
static Coro *ready_head = NULL;
static Coro *ready_tail = NULL;
static Coro *current_coro = NULL;
static Coro *all_coros_head = NULL;
static ucontext_t sched_ctx;
static int epfd = -1;
static CoreEngine *global_db = NULL;
static volatile bool keep_running = true;

static bool global_auth_enabled = false;
static char global_api_key[128] = {0};

static void enqueue_ready(Coro *c) {
    if (c->in_ready_queue) return;
    c->in_ready_queue = true;
    c->next = NULL;
    if (!ready_head) {
        ready_head = c;
        ready_tail = c;
    } else {
        ready_tail->next = c;
        ready_tail = c;
    }
}

static Coro* dequeue_ready() {
    if (!ready_head) return NULL;
    Coro *c = ready_head;
    ready_head = ready_head->next;
    if (!ready_head) {
        ready_tail = NULL;
    }
    c->in_ready_queue = false;
    c->next = NULL;
    return c;
}

static void perform_switch(Coro *old) {
#if ASAN_ANNOTATE_FIBERS
    __sanitizer_start_switch_fiber(&old->coro_fake_stack, NULL, 0);
#endif
    swapcontext(&old->ctx, &sched_ctx);
#if ASAN_ANNOTATE_FIBERS
    __sanitizer_finish_switch_fiber(old->sched_fake_stack, NULL, NULL);
#endif
}

static void yield() {
    if (!current_coro) return;
    Coro *old = current_coro;
    current_coro = NULL;
    perform_switch(old);
}

static void coop_sched_yield() {
    if (!current_coro) return;
    enqueue_ready(current_coro);
    Coro *old = current_coro;
    current_coro = NULL;
    perform_switch(old);
}

static long long read_cgroup_val(const char *path) {
    FILE *f = fopen(path, "r");
    if (!f) return 0;
    char buf[64];
    long long val = 0;
    if (fgets(buf, sizeof(buf), f)) {
        if (strncmp(buf, "max", 3) != 0) {
            val = atoll(buf);
        }
    }
    fclose(f);
    return val;
}

static long long get_free_memory() {
    static long long cached_free_mem = -1;
    static struct timespec last_check_time = {0, 0};
    
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) == 0) {
        if (cached_free_mem != -1) {
            long long diff_ms = (now.tv_sec - last_check_time.tv_sec) * 1000LL + 
                                (now.tv_nsec - last_check_time.tv_nsec) / 1000000LL;
            if (diff_ms >= 0 && diff_ms < 100) { // cache for 100 ms
                return cached_free_mem;
            }
        }
        last_check_time = now;
    }

    // Check cgroups v2 first, then cgroups v1
    long long limit = read_cgroup_val("/sys/fs/cgroup/memory.max");
    long long usage = read_cgroup_val("/sys/fs/cgroup/memory.current");
    if (limit == 0 || usage == 0) {
        limit = read_cgroup_val("/sys/fs/cgroup/memory/memory.limit_in_bytes");
        usage = read_cgroup_val("/sys/fs/cgroup/memory/memory.usage_in_bytes");
    }
    
    long long free_mem;
    if (limit > 0 && usage > 0) {
        long long free_cgroup = limit - usage;
        free_mem = free_cgroup > 0 ? free_cgroup : 0;
    } else {
        // Fallback to host sysinfo
        struct sysinfo si;
        if (sysinfo(&si) == 0) {
            free_mem = (long long)si.freeram * si.mem_unit;
        } else {
            // Default fallback if system calls fail (256 MB)
            free_mem = 256ULL * 1024 * 1024;
        }
    }
    
    cached_free_mem = free_mem;
    return free_mem;
}

static void free_coro(Coro *c) {
    if (!c) return;
    if (c->global_prev) {
        c->global_prev->global_next = c->global_next;
    } else {
        all_coros_head = c->global_next;
    }
    if (c->global_next) {
        c->global_next->global_prev = c->global_prev;
    }
    free(c);
}

static void coro_entry_wrapper(Coro *c) {
#if ASAN_ANNOTATE_FIBERS
    __sanitizer_finish_switch_fiber(c->sched_fake_stack, NULL, NULL);
#endif
    c->fn(c->arg);
    c->active = false;
    yield();
}

static Coro* spawn_coro(void (*fn)(void*), void *arg) {
    // Safety guard: Reject request if free system/container RAM is less than 64MB
    if (get_free_memory() < 64LL * 1024 * 1024) {
        return NULL;
    }

    if (__atomic_load_n(&active_coro_count, __ATOMIC_ACQUIRE) >= max_allowed_coros) {
        return NULL;
    }
    
    Coro *c = calloc(1, sizeof(Coro));
    if (!c) return NULL;
    
    c->active = true;
    c->fd = -1;
    c->in_ready_queue = false;
    
    // Add to global list
    c->global_next = all_coros_head;
    c->global_prev = NULL;
    if (all_coros_head) {
        all_coros_head->global_prev = c;
    }
    all_coros_head = c;
    
    c->fn = fn;
    c->arg = arg;
    c->idle_deadline_ms = INT64_MAX;
    c->abs_deadline_ms = now_ms() + abs_timeout_ms;
    
    getcontext(&c->ctx);
    c->ctx.uc_stack.ss_sp = c->stack;
    c->ctx.uc_stack.ss_size = STACK_SIZE;
    c->ctx.uc_link = &sched_ctx;
    
    makecontext(&c->ctx, (void (*)(void))coro_entry_wrapper, 1, c);
    enqueue_ready(c);
    
    __atomic_fetch_add(&active_coro_count, 1, __ATOMIC_RELEASE);
    return c;
}

static int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int update_epoll(int fd, uint32_t events, void *ptr) {
    struct epoll_event ev;
    ev.events = events;
    ev.data.ptr = ptr;
    if (epoll_ctl(epfd, EPOLL_CTL_MOD, fd, &ev) == -1) {
        if (epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev) == -1) {
            return -1;
        }
    }
    return 0;
}

static bool coop_deadline_exceeded(void) {
    if (!current_coro) return true;
    int64_t now = now_ms();
    return now > current_coro->idle_deadline_ms || now > current_coro->abs_deadline_ms;
}

static ssize_t coop_read(int fd, void *buf, size_t count) {
    while (1) {
        ssize_t n = read(fd, buf, count);
        if (n >= 0) return n;
        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            return -1;
        }
        if (coop_deadline_exceeded()) {
            errno = ETIMEDOUT;
            return -1;
        }
        current_coro->idle_deadline_ms = now_ms() + idle_timeout_ms;
        if (update_epoll(fd, EPOLLIN | EPOLLONESHOT, current_coro) == -1) {
            return -1;
        }
        yield();
    }
}

static ssize_t coop_write(int fd, const void *buf, size_t count) {
    size_t total_written = 0;
    const char *ptr = buf;
    while (total_written < count) {
        ssize_t n = write(fd, ptr + total_written, count - total_written);
        if (n > 0) {
            total_written += n;
            continue;
        }
        if (n == 0) {
            break;
        }
        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            return -1;
        }
        if (coop_deadline_exceeded()) {
            errno = ETIMEDOUT;
            return -1;
        }
        current_coro->idle_deadline_ms = now_ms() + idle_timeout_ms;
        if (update_epoll(fd, EPOLLOUT | EPOLLONESHOT, current_coro) == -1) {
            return -1;
        }
        yield();
    }
    return total_written;
}

static void send_error_response(int fd, ApiErrorCode code, const char *custom_message) {
    int status_code = 400;
    const char *status_text = "Bad Request";
    const char *err_code_str = NULL;
    const char *default_message = "";
    bool is_json = true;

    switch (code) {
        case ERR_BAD_REQUEST:
            status_code = 400;
            status_text = "Bad Request";
            is_json = false;
            default_message = "Bad Request";
            break;
        case ERR_INVALID_JSON:
            status_code = 400;
            status_text = "Bad Request";
            err_code_str = "INVALID_JSON";
            default_message = "invalid json";
            break;
        case ERR_KEY_TOO_LONG:
            status_code = 400;
            status_text = "Bad Request";
            err_code_str = "KEY_TOO_LONG";
            default_message = "key length exceeds maximum limit of 255 characters";
            break;
        case ERR_INVALID_INTEGER:
            status_code = 400;
            status_text = "Bad Request";
            err_code_str = "INVALID_INTEGER";
            default_message = "integer overflow, allowed ranges [-2147483648, 2147483647]";
            break;
        case ERR_LENGTH_REQUIRED:
            status_code = 411;
            status_text = "Length Required";
            err_code_str = "LENGTH_REQUIRED";
            default_message = "Content-Length required; chunked transfer encoding is not supported";
            break;
        case ERR_UNAUTHORIZED:
            status_code = 401;
            status_text = "Unauthorized";
            err_code_str = "UNAUTHORIZED";
            default_message = "Unauthorized";
            break;
        case ERR_KEY_NOT_FOUND:
            status_code = 404;
            status_text = "Not Found";
            err_code_str = "KEY_NOT_FOUND";
            default_message = "key not found";
            break;
        case ERR_METHOD_NOT_ALLOWED:
            status_code = 405;
            status_text = "Method Not Allowed";
            is_json = false;
            default_message = "Method Not Allowed";
            break;
        case ERR_VERSION_MISMATCH:
            status_code = 412;
            status_text = "Precondition Failed";
            err_code_str = "VERSION_MISMATCH";
            default_message = "version mismatch";
            break;
        case ERR_VALUE_TOO_LARGE:
            status_code = 413;
            status_text = "Payload Too Large";
            err_code_str = "VALUE_TOO_LARGE";
            default_message = "value length exceeds maximum limit of 16MB";
            break;
        case ERR_INTERNAL_SERVER_ERROR:
            status_code = 500;
            status_text = "Internal Server Error";
            err_code_str = "INTERNAL_SERVER_ERROR";
            default_message = "Internal Server Error";
            break;
        case ERR_SERVER_OVERLOADED:
            status_code = 503;
            status_text = "Service Unavailable";
            is_json = false;
            default_message = "503 Service Unavailable: Server is overloaded.";
            break;
    }

    const char *message = custom_message ? custom_message : default_message;

    char resp_buf[1024];
    if (is_json) {
        cJSON *root = cJSON_CreateObject();
        cJSON_AddStringToObject(root, "status", "error");
        cJSON_AddStringToObject(root, "code", err_code_str);
        
        if (code == ERR_KEY_NOT_FOUND) {
            cJSON_AddNullToObject(root, "data");
            cJSON *error_obj = cJSON_CreateObject();
            cJSON_AddStringToObject(error_obj, "message", message);
            cJSON_AddNullToObject(error_obj, "details");
            cJSON_AddItemToObject(root, "error", error_obj);
        } else {
            cJSON_AddStringToObject(root, "message", message);
        }
        
        char *rendered = cJSON_PrintUnformatted(root);
        cJSON_Delete(root);

        int len = snprintf(resp_buf, sizeof(resp_buf),
            "HTTP/1.1 %d %s\r\n"
            "Content-Type: application/json\r\n"
            "Content-Length: %zu\r\n"
            "Connection: close\r\n"
            "\r\n"
            "%s",
            status_code, status_text, strlen(rendered), rendered);
        
        coop_write(fd, resp_buf, len);
        free(rendered);
    } else {
        int len = snprintf(resp_buf, sizeof(resp_buf),
            "HTTP/1.1 %d %s\r\n"
            "Content-Length: %zu\r\n"
            "Connection: close\r\n"
            "\r\n"
            "%s",
            status_code, status_text, strlen(message), message);
        coop_write(fd, resp_buf, len);
    }
}

typedef struct {
    char *buf;
    size_t capacity;
    size_t length;
    bool first;
    size_t total_found;
    size_t limit;
    size_t offset;
    bool truncated;
} QueryResponseCtx;

static size_t get_max_query_buf_limit(void) {
    const char *env = getenv("MAX_QUERY_BUF_SIZE");
    if (env) {
        size_t val = (size_t)strtoul(env, NULL, 10);
        if (val > 0) return val;
    }
    return 16 * 1024 * 1024; // 16MB default
}

static bool ensure_capacity(QueryResponseCtx *ctx, size_t required) {
    if (required > SIZE_MAX - ctx->length) {
        ctx->truncated = true;
        return false;
    }
    size_t needed = ctx->length + required;
    if (needed >= get_max_query_buf_limit()) {
        ctx->truncated = true;
        return false;
    }
    if (needed >= ctx->capacity) {
        if (ctx->capacity > (SIZE_MAX / 2)) {
            ctx->truncated = true;
            return false;
        }
        size_t new_capacity = ctx->capacity * 2;
        if (new_capacity < needed) {
            new_capacity = needed;
        }
        char *new_buf = realloc(ctx->buf, new_capacity);
        if (!new_buf) {
            fprintf(stderr, "[OOM ALERT] Failed to reallocate buffer! Memory pressure detected.\n");
            ctx->truncated = true;
            return false;
        }
        ctx->capacity = new_capacity;
        ctx->buf = new_buf;
    }
    return true;
}

static bool append_escaped_n(QueryResponseCtx *ctx, const char *str, size_t len) {
    // Worst case per byte: \u00XX (6 chars). Reserve generously.
    if (len > (SIZE_MAX - 16) / 6) {
        ctx->truncated = true;
        return false;
    }
    size_t required = len * 6 + 16;
    if (!ensure_capacity(ctx, required)) {
        return false;
    }
    char *p = ctx->buf + ctx->length;
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)str[i];
        if (c == '"' || c == '\\') {
            *p++ = '\\';
            *p++ = (char)c;
        } else if (c == '\n') {
            *p++ = '\\'; *p++ = 'n';
        } else if (c == '\r') {
            *p++ = '\\'; *p++ = 'r';
        } else if (c == '\t') {
            *p++ = '\\'; *p++ = 't';
        } else if (c == '\b') {
            *p++ = '\\'; *p++ = 'b';
        } else if (c == '\f') {
            *p++ = '\\'; *p++ = 'f';
        } else if (c < 0x20) {
            snprintf(p, 7, "\\u%04x", c);
            p += 6;
        } else {
            *p++ = (char)c;
        }
    }
    *p = '\0';
    ctx->length = p - ctx->buf;
    return true;
}

static bool append_escaped(QueryResponseCtx *ctx, const char *str) {
    return append_escaped_n(ctx, str, strlen(str));
}

static void append_to_ctx(QueryResponseCtx *ctx, const char *str) {
    size_t len = strlen(str);
    if (!ensure_capacity(ctx, len + 1)) return;
    memcpy(ctx->buf + ctx->length, str, len);
    ctx->length += len;
    ctx->buf[ctx->length] = '\0';
}

static void query_cb(const char *key, const RawValue *val, void *user_data) {
    QueryResponseCtx *ctx = (QueryResponseCtx*)user_data;
    size_t match_index = ctx->total_found++;
    
    if (match_index < ctx->offset) {
        return;
    }
    if (ctx->limit > SIZE_MAX - ctx->offset || match_index >= ctx->offset + ctx->limit) {
        return;
    }
    
    if (ctx->first) {
        ctx->first = false;
        append_to_ctx(ctx, "{\"key\":\"");
    } else {
        append_to_ctx(ctx, ",{\"key\":\"");
    }
    if (!append_escaped(ctx, key)) return;
    append_to_ctx(ctx, "\",\"value\":\"");
    
    if (val) {
        if (val->type == VAL_INT) {
            int int_val = 0;
            if (val->size >= sizeof(int)) {
                memcpy(&int_val, val->data, sizeof(int));
            }
            char int_buf[32];
            snprintf(int_buf, sizeof(int_buf), "%d", int_val);
            if (!append_escaped(ctx, int_buf)) return;
        } else {
            if (val->data) {
                size_t len = val->size;
                if (len > 0 && ((const char*)val->data)[len - 1] == '\0') {
                    len--;
                }
                if (!append_escaped_n(ctx, (const char*)val->data, len)) return;
            } else {
                if (!append_escaped(ctx, "")) return;
            }
        }
    } else {
        if (!append_escaped(ctx, "")) return;
    }
    
    append_to_ctx(ctx, "\"}");
}

static bool check_x_api_key(const char *headers) {
    char *x_api_key_hdr = strcasestr(headers, "X-API-Key:");
    if (!x_api_key_hdr) return false;
    char req_key[128] = {0};
    if (sscanf(x_api_key_hdr + 10, "%127s", req_key) == 1) {
        return strcmp(req_key, global_api_key) == 0;
    }
    return false;
}

static bool check_auth_bearer(const char *headers) {
    char *auth_hdr = strcasestr(headers, "Authorization:");
    if (!auth_hdr) return false;
    char bearer[32] = {0};
    char req_key[128] = {0};
    if (sscanf(auth_hdr + 14, "%31s %127s", bearer, req_key) == 2) {
        return strcasecmp(bearer, "Bearer") == 0 && strcmp(req_key, global_api_key) == 0;
    }
    return false;
}

static bool authenticate_request(const char *headers, int fd) {
    if (!global_auth_enabled) return true;
    
    if (check_x_api_key(headers) || check_auth_bearer(headers)) {
        return true;
    }

    send_error_response(fd, ERR_UNAUTHORIZED, NULL);
    return false;
}

static void handle_root_endpoint(int fd) {
    cJSON *root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "status", "success");
    cJSON_AddStringToObject(root, "code", "OK");
    
    cJSON *data_obj = cJSON_CreateObject();
    cJSON_AddStringToObject(data_obj, "name", "ZetaDB");
    cJSON_AddStringToObject(data_obj, "version", "1.1.0");
    cJSON_AddStringToObject(data_obj, "description", "Lightweight, high-performance coroutine-based key-value database");
    
    cJSON *endpoints = cJSON_CreateArray();
    
    cJSON *ep_crud = cJSON_CreateObject();
    cJSON_AddStringToObject(ep_crud, "path", "/<key>");
    cJSON *methods_crud = cJSON_CreateArray();
    cJSON_AddItemToArray(methods_crud, cJSON_CreateString("GET"));
    cJSON_AddItemToArray(methods_crud, cJSON_CreateString("POST"));
    cJSON_AddItemToArray(methods_crud, cJSON_CreateString("PUT"));
    cJSON_AddItemToArray(methods_crud, cJSON_CreateString("DELETE"));
    cJSON_AddItemToObject(ep_crud, "methods", methods_crud);
    cJSON_AddStringToObject(ep_crud, "description", "CRUD operations on keys");
    cJSON_AddItemToArray(endpoints, ep_crud);
    
    cJSON *ep_exists = cJSON_CreateObject();
    cJSON_AddStringToObject(ep_exists, "path", "/exists/<key>");
    cJSON *methods_exists = cJSON_CreateArray();
    cJSON_AddItemToArray(methods_exists, cJSON_CreateString("GET"));
    cJSON_AddItemToObject(ep_exists, "methods", methods_exists);
    cJSON_AddStringToObject(ep_exists, "description", "Check if a key exists");
    cJSON_AddItemToArray(endpoints, ep_exists);

    cJSON *ep_query = cJSON_CreateObject();
    cJSON_AddStringToObject(ep_query, "path", "/query");
    cJSON *methods_query = cJSON_CreateArray();
    cJSON_AddItemToArray(methods_query, cJSON_CreateString("GET"));
    cJSON_AddItemToObject(ep_query, "methods", methods_query);
    cJSON_AddStringToObject(ep_query, "description", "Search keys with prefix, suffix, substring, or wildcard queries");
    cJSON_AddItemToArray(endpoints, ep_query);

    cJSON *ep_bulk_get = cJSON_CreateObject();
    cJSON_AddStringToObject(ep_bulk_get, "path", "/bulk/get");
    cJSON *methods_bulk_get = cJSON_CreateArray();
    cJSON_AddItemToArray(methods_bulk_get, cJSON_CreateString("POST"));
    cJSON_AddItemToObject(ep_bulk_get, "methods", methods_bulk_get);
    cJSON_AddStringToObject(ep_bulk_get, "description", "Retrieve multiple keys in a single request");
    cJSON_AddItemToArray(endpoints, ep_bulk_get);

    cJSON *ep_bulk_put = cJSON_CreateObject();
    cJSON_AddStringToObject(ep_bulk_put, "path", "/bulk/put");
    cJSON *methods_bulk_put = cJSON_CreateArray();
    cJSON_AddItemToArray(methods_bulk_put, cJSON_CreateString("POST"));
    cJSON_AddItemToObject(ep_bulk_put, "methods", methods_bulk_put);
    cJSON_AddStringToObject(ep_bulk_put, "description", "Insert or update multiple keys in a single request");
    cJSON_AddItemToArray(endpoints, ep_bulk_put);

    cJSON *ep_bulk_delete = cJSON_CreateObject();
    cJSON_AddStringToObject(ep_bulk_delete, "path", "/bulk/delete");
    cJSON *methods_bulk_delete = cJSON_CreateArray();
    cJSON_AddItemToArray(methods_bulk_delete, cJSON_CreateString("POST"));
    cJSON_AddItemToObject(ep_bulk_delete, "methods", methods_bulk_delete);
    cJSON_AddStringToObject(ep_bulk_delete, "description", "Delete multiple keys in a single request");
    cJSON_AddItemToArray(endpoints, ep_bulk_delete);

    cJSON *ep_stats = cJSON_CreateObject();
    cJSON_AddStringToObject(ep_stats, "path", "/stats");
    cJSON *methods_stats = cJSON_CreateArray();
    cJSON_AddItemToArray(methods_stats, cJSON_CreateString("GET"));
    cJSON_AddItemToObject(ep_stats, "methods", methods_stats);
    cJSON_AddStringToObject(ep_stats, "description", "Retrieve database statistics");
    cJSON_AddItemToArray(endpoints, ep_stats);

    cJSON *ep_metrics = cJSON_CreateObject();
    cJSON_AddStringToObject(ep_metrics, "path", "/metrics");
    cJSON *methods_metrics = cJSON_CreateArray();
    cJSON_AddItemToArray(methods_metrics, cJSON_CreateString("GET"));
    cJSON_AddItemToObject(ep_metrics, "methods", methods_metrics);
    cJSON_AddStringToObject(ep_metrics, "description", "Retrieve Prometheus metrics");
    cJSON_AddItemToArray(endpoints, ep_metrics);

    cJSON_AddItemToObject(data_obj, "endpoints", endpoints);
    cJSON_AddItemToObject(root, "data", data_obj);
    cJSON_AddNullToObject(root, "error");
    
    char *rendered = cJSON_PrintUnformatted(root);
    cJSON_Delete(root);
    
    char headers_resp[256];
    int h_len = snprintf(headers_resp, sizeof(headers_resp),
        "HTTP/1.1 200 OK\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: %zu\r\n"
        "Connection: close\r\n"
        "\r\n",
        rendered ? strlen(rendered) : 0);
    size_t write_h_len = 0;
    if (h_len > 0) {
        write_h_len = ((size_t)h_len >= sizeof(headers_resp)) ? (sizeof(headers_resp) - 1) : (size_t)h_len;
    }
    coop_write(fd, headers_resp, write_h_len);
    if (rendered) {
        coop_write(fd, rendered, strlen(rendered));
        free(rendered);
    }
}

static void handle_stats_endpoint(int fd) {
    EngineStats stats;
    engine_get_stats(global_db, &stats);
    
    cJSON *root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "status", "success");
    cJSON_AddStringToObject(root, "code", "OK");
    
    cJSON *data_obj = cJSON_CreateObject();
    cJSON_AddNumberToObject(data_obj, "total_keys", (double)stats.total_keys);
    cJSON_AddNumberToObject(data_obj, "memory_bytes", (double)stats.total_value_bytes);
    cJSON_AddNumberToObject(data_obj, "cas_conflicts", (double)stats.num_cas_conflict);
    cJSON_AddItemToObject(root, "data", data_obj);
    
    cJSON_AddNullToObject(root, "error");
    
    char *rendered = cJSON_PrintUnformatted(root);
    cJSON_Delete(root);
    
    char headers_resp[256];
    int h_len = snprintf(headers_resp, sizeof(headers_resp),
        "HTTP/1.1 200 OK\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: %zu\r\n"
        "Connection: close\r\n"
        "\r\n",
        rendered ? strlen(rendered) : 0);
    size_t write_h_len = 0;
    if (h_len > 0) {
        write_h_len = ((size_t)h_len >= sizeof(headers_resp)) ? (sizeof(headers_resp) - 1) : (size_t)h_len;
    }
    coop_write(fd, headers_resp, write_h_len);
    if (rendered) {
        coop_write(fd, rendered, strlen(rendered));
        free(rendered);
    }
}

static int json_escape_into(char *dst, size_t dst_cap, const char *src, size_t src_len);

static void handle_exists_endpoint(int fd, const char *key) {
    if (engine_exists(global_db, key)) {
        // The key comes from the raw URL path and may contain characters
        // that must be JSON-escaped (" or control chars).
        size_t klen = strlen(key);
        size_t cap = klen * 6 + 256; // worst-case escaping + JSON wrapper
        char *body_buf = malloc(cap);
        if (!body_buf) {
            send_error_response(fd, ERR_INTERNAL_SERVER_ERROR, NULL);
            return;
        }
        int body_len = snprintf(body_buf, cap,
            "{\"status\":\"success\",\"code\":\"OK\",\"data\":{\"key\":\"");
        int esc_len = json_escape_into(body_buf + body_len, cap - (size_t)body_len, key, klen);
        if (esc_len < 0) {
            free(body_buf);
            send_error_response(fd, ERR_INTERNAL_SERVER_ERROR, NULL);
            return;
        }
        body_len += esc_len;
        body_len += snprintf(body_buf + body_len, cap - (size_t)body_len,
            "\",\"exists\":true},\"error\":null}");

        char headers_resp[256];
        int h_len = snprintf(headers_resp, sizeof(headers_resp),
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: application/json\r\n"
            "Content-Length: %d\r\n"
            "Connection: keep-alive\r\n"
            "\r\n",
            body_len);

        size_t write_h_len = 0;
        if (h_len > 0) {
            write_h_len = ((size_t)h_len >= sizeof(headers_resp)) ? (sizeof(headers_resp) - 1) : (size_t)h_len;
        }
        coop_write(fd, headers_resp, write_h_len);
        coop_write(fd, body_buf, (size_t)body_len);
        free(body_buf);
    } else {
        send_error_response(fd, ERR_KEY_NOT_FOUND, NULL);
    }
}

static void handle_metrics_endpoint(int fd) {
    EngineStats stats;
    engine_get_stats(global_db, &stats);
    
    char *body_buf = malloc(4096);
    if (!body_buf) return;
    int body_len = snprintf(body_buf, 4096,
        "# HELP zeta_db_gets_total Total number of GET operations.\n"
        "# TYPE zeta_db_gets_total counter\n"
        "zeta_db_gets_total %lu\n\n"
        "# HELP zeta_db_get_misses_total Total number of GET operations that resulted in a miss.\n"
        "# TYPE zeta_db_get_misses_total counter\n"
        "zeta_db_get_misses_total %lu\n\n"
        "# HELP zeta_db_puts_total Total number of PUT operations.\n"
        "# TYPE zeta_db_puts_total counter\n"
        "zeta_db_puts_total %lu\n\n"
        "# HELP zeta_db_deletes_total Total number of DELETE operations.\n"
        "# TYPE zeta_db_deletes_total counter\n"
        "zeta_db_deletes_total %lu\n\n"
        "# HELP zeta_db_cas_success_total Total number of successful CAS operations.\n"
        "# TYPE zeta_db_cas_success_total counter\n"
        "zeta_db_cas_success_total %lu\n\n"
        "# HELP zeta_db_cas_conflict_total Total number of CAS version conflicts.\n"
        "# TYPE zeta_db_cas_conflict_total counter\n"
        "zeta_db_cas_conflict_total %lu\n\n"
        "# HELP zeta_db_keys_active Number of active keys in the database.\n"
        "# TYPE zeta_db_keys_active gauge\n"
        "zeta_db_keys_active %lu\n\n"
        "# HELP zeta_db_value_bytes Total memory size of active values in bytes.\n"
        "# TYPE zeta_db_value_bytes gauge\n"
        "zeta_db_value_bytes %lu\n\n"
        "# HELP zeta_db_shard_keys Number of keys in a specific shard.\n"
        "# TYPE zeta_db_shard_keys gauge\n",
        (unsigned long)stats.num_gets,
        (unsigned long)stats.num_get_misses,
        (unsigned long)stats.num_puts,
        (unsigned long)stats.num_deletes,
        (unsigned long)stats.num_cas_success,
        (unsigned long)stats.num_cas_conflict,
        (unsigned long)stats.total_keys,
        (unsigned long)stats.total_value_bytes
    );
    if (body_len < 0) {
        free(body_buf);
        return;
    }
    if (body_len >= 4096) {
        body_len = 4095;
    }
    
    for (int i = 0; i < 16; i++) {
        int remaining = 4096 - body_len;
        if (remaining > 1) {
            int written = snprintf(body_buf + body_len, remaining,
                "zeta_db_shard_keys{shard=\"%d\"} %lu\n",
                i, (unsigned long)stats.keys_per_shard[i]);
            if (written > 0) {
                if (written >= remaining) {
                    body_len = 4095;
                } else {
                    body_len += written;
                }
            }
        }
    }
    
    int remaining = 4096 - body_len;
    if (remaining > 1) {
        int written = snprintf(body_buf + body_len, remaining, "\n");
        if (written > 0) {
            if (written >= remaining) {
                body_len = 4095;
            } else {
                body_len += written;
            }
        }
    }
    
    char resp_headers[512];
    int h_len = snprintf(resp_headers, sizeof(resp_headers),
        "HTTP/1.1 200 OK\r\n"
        "Content-Type: text/plain; version=0.0.4\r\n"
        "Content-Length: %d\r\n"
        "Connection: close\r\n"
        "\r\n",
        body_len);
        
    size_t write_h_len = 0;
    if (h_len > 0) {
        write_h_len = ((size_t)h_len >= sizeof(resp_headers)) ? (sizeof(resp_headers) - 1) : (size_t)h_len;
    }
    coop_write(fd, resp_headers, write_h_len);
    coop_write(fd, body_buf, body_len);
    free(body_buf);
}

static inline bool is_hex_escape(const char *src, size_t idx) {
    return src[idx] == '%' && src[idx+1] != '\0' && src[idx+2] != '\0';
}

// Extract a URL query parameter value (raw, still percent-encoded) from a
// path such as "/key?type=int&limit=5". Returns false if absent.
static bool get_query_param(const char *path, const char *name, char *out, size_t out_len) {
    if (!path || !name || !out || out_len == 0) return false;
    const char *q = strchr(path, '?');
    if (!q) return false;
    q++;

    size_t name_len = strlen(name);
    while (*q) {
        const char *amp = strchr(q, '&');
        size_t tok_len = amp ? (size_t)(amp - q) : strlen(q);
        if (tok_len > name_len && strncmp(q, name, name_len) == 0 && q[name_len] == '=') {
            size_t val_len = tok_len - name_len - 1;
            if (val_len >= out_len) val_len = out_len - 1;
            memcpy(out, q + name_len + 1, val_len);
            out[val_len] = '\0';
            return true;
        }
        if (!amp) break;
        q = amp + 1;
    }
    return false;
}

static void url_decode(const char *src, char *dst, size_t max_len) {
    size_t d_idx = 0;
    for (size_t s_idx = 0; src[s_idx] && d_idx + 1 < max_len; s_idx++) {
        if (is_hex_escape(src, s_idx) &&
            isxdigit((unsigned char)src[s_idx+1]) && isxdigit((unsigned char)src[s_idx+2])) {
            char hex[3] = { src[s_idx+1], src[s_idx+2], '\0' };
            dst[d_idx++] = (char)strtol(hex, NULL, 16);
            s_idx += 2;
        } else if (src[s_idx] == '+') {
            dst[d_idx++] = ' ';
        } else {
            dst[d_idx++] = src[s_idx];
        }
    }
    dst[d_idx] = '\0';
}

static void extract_query_substring(const char *key, const char *actual_key, char *sub_buf, size_t max_len) {
    const char *substring = "";
    char q_buf[256];
    if (strncmp(actual_key, "query/", 6) == 0) {
        substring = actual_key + 6;
    } else if (get_query_param(key, "q", q_buf, sizeof(q_buf))) {
        substring = q_buf;
    } else if (get_query_param(key, "filter", q_buf, sizeof(q_buf))) {
        substring = q_buf;
    }
    strncpy(sub_buf, substring, max_len - 1);
    sub_buf[max_len - 1] = '\0';
    char *amp = strchr(sub_buf, '&');
    if (amp) {
        *amp = '\0';
    }
}

static void send_500_response(int fd) {
    fprintf(stderr, "[OOM ALERT] Failed to allocate final query response buffer! Memory pressure detected.\n");
    send_error_response(fd, ERR_INTERNAL_SERVER_ERROR, NULL);
}

static void handle_query_endpoint(int fd, const char *key, const char *actual_key) {
    char sub_buf[256];
    extract_query_substring(key, actual_key, sub_buf, sizeof(sub_buf));
    
    char decoded[256];
    url_decode(sub_buf, decoded, sizeof(decoded));

    QueryResponseCtx ctx = {
        .capacity = 8192,
        .length = 0,
        .first = true,
        .total_found = 0,
        .limit = 10,
        .offset = 0,
        .truncated = false
    };
    ctx.buf = malloc(ctx.capacity);
    if (!ctx.buf) {
        send_500_response(fd);
        return;
    }
    ctx.buf[0] = '\0';

    char num_buf[32];
    if (get_query_param(key, "limit", num_buf, sizeof(num_buf))) {
        ctx.limit = (size_t)strtoul(num_buf, NULL, 10);
    }
    if (get_query_param(key, "offset", num_buf, sizeof(num_buf))) {
        ctx.offset = (size_t)strtoul(num_buf, NULL, 10);
    }

    char type_buf[64] = "substring";
    get_query_param(key, "type", type_buf, sizeof(type_buf));

    engine_search(global_db, decoded, type_buf, &ctx, query_cb);

    if (ctx.length > SIZE_MAX - 512) {
        free(ctx.buf);
        send_500_response(fd);
        return;
    }
    char *final_buf = malloc(ctx.length + 512);
    if (!final_buf) {
        free(ctx.buf);
        send_500_response(fd);
        return;
    }
    size_t final_buf_sz = ctx.length + 512;
    int final_len = snprintf(final_buf, final_buf_sz,
        "{\"status\":\"success\",\"code\":\"OK\",\"data\":{\"total\":%zu,\"limit\":%zu,\"offset\":%zu,\"truncated\":%s,\"results\":[%s]},\"error\":null}",
        ctx.total_found, ctx.limit, ctx.offset, ctx.truncated ? "true" : "false", ctx.buf);

    size_t write_final_len = 0;
    if (final_len > 0) {
        write_final_len = ((size_t)final_len >= final_buf_sz) ? (final_buf_sz - 1) : (size_t)final_len;
    }

    char headers_resp[512];
    int h_len = snprintf(headers_resp, sizeof(headers_resp),
        "HTTP/1.1 200 OK\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: %zu\r\n"
        "Connection: close\r\n"
        "\r\n",
        write_final_len);
    
    size_t write_h_len = 0;
    if (h_len > 0) {
        write_h_len = ((size_t)h_len >= sizeof(headers_resp)) ? (sizeof(headers_resp) - 1) : (size_t)h_len;
    }
    
    coop_write(fd, headers_resp, write_h_len);
    coop_write(fd, final_buf, write_final_len);
    free(ctx.buf);
    free(final_buf);
}

static void handle_crud_delete(int fd, const char *actual_key) {
    // engine_delete returns false both when the key is absent and when the
    // tombstone could not be persisted, so check existence up front to tell
    // a 404 apart from a 500. No yield can happen between these calls.
    bool existed = engine_exists(global_db, actual_key);
    bool deleted = engine_delete(global_db, actual_key);
    if (!deleted) {
        if (existed) {
            send_error_response(fd, ERR_INTERNAL_SERVER_ERROR, "delete failed");
        } else {
            send_error_response(fd, ERR_KEY_NOT_FOUND, NULL);
        }
        return;
    }
    if (deleted) {
        cJSON *root = cJSON_CreateObject();
        cJSON_AddStringToObject(root, "status", "success");
        cJSON_AddStringToObject(root, "code", "OK");
        cJSON_AddNullToObject(root, "data");
        cJSON_AddNullToObject(root, "error");
        char *rendered = cJSON_PrintUnformatted(root);
        
        char headers_resp[256];
        int h_len = snprintf(headers_resp, sizeof(headers_resp),
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: application/json\r\n"
            "Content-Length: %zu\r\n"
            "Connection: close\r\n"
            "\r\n",
            rendered ? strlen(rendered) : 0);
        
        size_t write_h_len = 0;
        if (h_len > 0) {
            write_h_len = ((size_t)h_len >= sizeof(headers_resp)) ? (sizeof(headers_resp) - 1) : (size_t)h_len;
        }
        coop_write(fd, headers_resp, write_h_len);
        if (rendered) {
            coop_write(fd, rendered, strlen(rendered));
            free(rendered);
        }
        cJSON_Delete(root);
    } else {
        send_error_response(fd, ERR_KEY_NOT_FOUND, NULL);
    }
}

static void add_val_data_to_json(cJSON *data_obj, const RawValue *val) {
    if (val->type == VAL_STRING) {
        cJSON_AddStringToObject(data_obj, "type", "VAL_STRING");
        if (val->size > SIZE_MAX - 1) {
            cJSON_AddStringToObject(data_obj, "value", "");
        } else {
            char *safe_str = malloc(val->size + 1);
            if (safe_str) {
                if (val->data && val->size > 0) {
                    memcpy(safe_str, val->data, val->size);
                }
                safe_str[val->size] = '\0';
                cJSON_AddStringToObject(data_obj, "value", safe_str);
                free(safe_str);
            } else {
                cJSON_AddStringToObject(data_obj, "value", "");
            }
        }
    } else if (val->type == VAL_INT) {
        int val_to_add = 0;
        if (val->size >= sizeof(int) && val->data) {
            val_to_add = *(int*)val->data;
        }
        cJSON_AddStringToObject(data_obj, "type", "VAL_INT");
        cJSON_AddNumberToObject(data_obj, "value", val_to_add);
    } else {
        cJSON_AddStringToObject(data_obj, "type", "VAL_JSON_BLOB");
        if (val->size > SIZE_MAX - 1) {
            cJSON_AddStringToObject(data_obj, "value", "");
        } else {
            char *safe_str = malloc(val->size + 1);
            if (safe_str) {
                if (val->data && val->size > 0) {
                    memcpy(safe_str, val->data, val->size);
                }
                safe_str[val->size] = '\0';
                cJSON *inner = cJSON_Parse(safe_str);
                if (inner) {
                    cJSON_AddItemToObject(data_obj, "value", inner);
                } else {
                    cJSON_AddStringToObject(data_obj, "value", safe_str);
                }
                free(safe_str);
            } else {
                cJSON_AddStringToObject(data_obj, "value", "");
            }
        }
    }
}

// Escape 'src' as JSON string content (no surrounding quotes) into dst.
// Returns the number of bytes written, or -1 if dst is too small.
static int json_escape_into(char *dst, size_t dst_cap, const char *src, size_t src_len) {
    size_t out = 0;
    for (size_t i = 0; i < src_len; i++) {
        unsigned char c = (unsigned char)src[i];
        char tmp[8];
        size_t n;
        if (c == '"' || c == '\\') {
            tmp[0] = '\\'; tmp[1] = (char)c; n = 2;
        } else if (c == '\n') {
            tmp[0] = '\\'; tmp[1] = 'n'; n = 2;
        } else if (c == '\r') {
            tmp[0] = '\\'; tmp[1] = 'r'; n = 2;
        } else if (c == '\t') {
            tmp[0] = '\\'; tmp[1] = 't'; n = 2;
        } else if (c == '\b') {
            tmp[0] = '\\'; tmp[1] = 'b'; n = 2;
        } else if (c == '\f') {
            tmp[0] = '\\'; tmp[1] = 'f'; n = 2;
        } else if (c < 0x20) {
            snprintf(tmp, sizeof(tmp), "\\u%04x", c);
            n = 6;
        } else {
            tmp[0] = (char)c; n = 1;
        }
        if (out + n + 1 > dst_cap) return -1;
        memcpy(dst + out, tmp, n);
        out += n;
    }
    dst[out] = '\0';
    return (int)out;
}

static void handle_crud_get_value(int fd, const char *actual_key) {
    RawValue *val = engine_get(global_db, actual_key);
    char headers_resp[256];
    int h_len;
    
    if (val) {
        // Fast serialization path to avoid cJSON malloc/free/print overhead
        char body_buf[8192];
        int body_len = 0;
        
        if (val->type == VAL_INT) {
            int int_val = 0;
            if (val->size >= sizeof(int) && val->data) {
                int_val = *(int*)val->data;
            }
            body_len = snprintf(body_buf, sizeof(body_buf),
                "{\"status\":\"success\",\"code\":\"OK\",\"data\":{\"version\":%lu,\"type\":\"VAL_INT\",\"value\":%d},\"error\":null}",
                (unsigned long)val->version, int_val);
        } else if (val->type == VAL_STRING) {
            size_t str_len = val->size;
            if (str_len > 0 && val->data && ((const char*)val->data)[str_len - 1] == '\0') {
                str_len--; // exclude the stored NUL terminator
            }
            // Fast path: worst-case JSON escaping needs up to 6 bytes per char
            if (val->data && str_len <= (sizeof(body_buf) - 512) / 6) {
                body_len = snprintf(body_buf, sizeof(body_buf),
                    "{\"status\":\"success\",\"code\":\"OK\",\"data\":{\"version\":%lu,\"type\":\"VAL_STRING\",\"value\":\"",
                    (unsigned long)val->version);
                int esc_len = json_escape_into(body_buf + body_len, sizeof(body_buf) - (size_t)body_len,
                                               (const char*)val->data, str_len);
                if (esc_len >= 0) {
                    body_len += esc_len;
                    body_len += snprintf(body_buf + body_len, sizeof(body_buf) - (size_t)body_len,
                        "\"},\"error\":null}");
                } else {
                    body_len = 0; // extremely unlikely; fall through to cJSON below
                    goto string_fallback;
                }
            } else {
string_fallback:;
                // Fallback to cJSON for extremely large strings (edge case)
                cJSON *root = cJSON_CreateObject();
                cJSON_AddStringToObject(root, "status", "success");
                cJSON_AddStringToObject(root, "code", "OK");
                cJSON *data_obj = cJSON_CreateObject();
                cJSON_AddNumberToObject(data_obj, "version", (double)val->version);
                add_val_data_to_json(data_obj, val);
                cJSON_AddItemToObject(root, "data", data_obj);
                cJSON_AddNullToObject(root, "error");
                char *rendered = cJSON_PrintUnformatted(root);
                cJSON_Delete(root);
                if (rendered) {
                    size_t r_len = strlen(rendered);
                    h_len = snprintf(headers_resp, sizeof(headers_resp),
                        "HTTP/1.1 200 OK\r\n"
                        "Content-Type: application/json\r\n"
                        "Content-Length: %zu\r\n"
                        "Connection: keep-alive\r\n"
                        "\r\n", r_len);
                    coop_write(fd, headers_resp, h_len);
                    coop_write(fd, rendered, r_len);
                    free(rendered);
                }
                return;
            }
        } else { // VAL_JSON_BLOB
            // Bound the embedded blob: it may not be NUL-terminated inside
            // val->size, so never print it with an unbounded %s.
            size_t blob_len = val->size;
            if (blob_len > 0 && val->data && ((const char*)val->data)[blob_len - 1] == '\0') {
                blob_len--;
            }
            if (val->data && blob_len < sizeof(body_buf) - 256) {
                body_len = snprintf(body_buf, sizeof(body_buf),
                    "{\"status\":\"success\",\"code\":\"OK\",\"data\":{\"version\":%lu,\"type\":\"VAL_JSON_BLOB\",\"value\":%.*s},\"error\":null}",
                    (unsigned long)val->version, (int)blob_len, (char*)val->data);
            } else {
                cJSON *root = cJSON_CreateObject();
                cJSON_AddStringToObject(root, "status", "success");
                cJSON_AddStringToObject(root, "code", "OK");
                cJSON *data_obj = cJSON_CreateObject();
                cJSON_AddNumberToObject(data_obj, "version", (double)val->version);
                add_val_data_to_json(data_obj, val);
                cJSON_AddItemToObject(root, "data", data_obj);
                cJSON_AddNullToObject(root, "error");
                char *rendered = cJSON_PrintUnformatted(root);
                cJSON_Delete(root);
                if (rendered) {
                    size_t r_len = strlen(rendered);
                    h_len = snprintf(headers_resp, sizeof(headers_resp),
                        "HTTP/1.1 200 OK\r\n"
                        "Content-Type: application/json\r\n"
                        "Content-Length: %zu\r\n"
                        "Connection: keep-alive\r\n"
                        "\r\n", r_len);
                    coop_write(fd, headers_resp, h_len);
                    coop_write(fd, rendered, r_len);
                    free(rendered);
                }
                return;
            }
        }
        
        h_len = snprintf(headers_resp, sizeof(headers_resp),
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: application/json\r\n"
            "Content-Length: %d\r\n"
            "Connection: keep-alive\r\n"
            "\r\n",
            body_len);
        coop_write(fd, headers_resp, h_len);
        coop_write(fd, body_buf, body_len);
    } else {
        send_error_response(fd, ERR_KEY_NOT_FOUND, NULL);
    }
}

static void handle_crud_get(int fd, const char *actual_key, bool is_delete) {
    if (is_delete) {
        handle_crud_delete(fd, actual_key);
    } else {
        handle_crud_get_value(fd, actual_key);
    }
}

static inline bool is_whitespace(char c) {
    return c == ' ' || c == '\t' || c == '\r' || c == '\n';
}

typedef struct {
    bool is_cas;
    uint64_t expected_version;
} CasParams;

// Parse CAS parameters from the query string.
//
//   cas=true|yes|on|1    → CAS enabled; version from expected_version=/version= (default 0)
//   cas=false|no|off|0   → CAS explicitly disabled (unconditional write)
//   cas=<other integer>  → invalid: versions belong in expected_version= (400)
//   cas=<anything else>  → invalid (400)
//   no cas param         → CAS enabled iff expected_version= or version= is present
//
// expected_version= takes precedence over version= (deprecated alias).
// Returns false and sets *invalid when a parameter value is malformed.
static bool parse_cas_params(const char *path, CasParams *out, bool *invalid) {
    out->is_cas = false;
    out->expected_version = 0;
    *invalid = false;

    // cas_state: 0 = absent, 1 = true, -1 = false
    int cas_state = 0;
    char cas_val[32];
    if (get_query_param(path, "cas", cas_val, sizeof(cas_val))) {
        if (!strcasecmp(cas_val, "true") || !strcasecmp(cas_val, "yes") ||
            !strcasecmp(cas_val, "on") || strcmp(cas_val, "1") == 0) {
            cas_state = 1;
        } else if (!strcasecmp(cas_val, "false") || !strcasecmp(cas_val, "no") ||
                   !strcasecmp(cas_val, "off") || strcmp(cas_val, "0") == 0) {
            cas_state = -1;
        } else {
            *invalid = true;
            return false;
        }
    }

    char ev_val[32];
    const char *ver_str = NULL;
    if (get_query_param(path, "expected_version", ev_val, sizeof(ev_val))) {
        ver_str = ev_val;
    } else if (get_query_param(path, "version", ev_val, sizeof(ev_val))) {
        ver_str = ev_val;
    }

    uint64_t ver = 0;
    bool has_ver = false;
    if (ver_str) {
        char *end = NULL;
        errno = 0;
        unsigned long long v = strtoull(ver_str, &end, 10);
        if (end == ver_str || *end != '\0' || errno == ERANGE) {
            *invalid = true;
            return false;
        }
        ver = (uint64_t)v;
        has_ver = true;
    }

    if (cas_state < 0) {
        out->is_cas = false;                    // explicit cas=false wins
    } else if (cas_state > 0) {
        out->is_cas = true;
        out->expected_version = has_ver ? ver : 0;
    } else {
        out->is_cas = has_ver;                  // version param alone implies CAS
        out->expected_version = ver;
    }
    return true;
}

static inline bool is_out_of_bounds(long long val) {
    return val < -2147483648LL || val > 2147483647LL;
}

static inline bool is_conversion_error(long long val, const char *str, const char *endptr) {
    if (errno == ERANGE) return true;
    if (is_out_of_bounds(val)) return true;
    return endptr == str || *endptr != '\0';
}

static bool is_valid_int32(const char *str, int *out_val) {
    char *endptr = NULL;
    errno = 0;
    long long val_parsed = strtoll(str, &endptr, 10);
    if (endptr) {
        while (is_whitespace(*endptr)) {
            endptr++;
        }
    }
    if (is_conversion_error(val_parsed, str, endptr)) {
        return false;
    }
    *out_val = (int)val_parsed;
    return true;
}

static char* read_request_body(const RequestInfo *req, size_t *out_len) {
    size_t content_len = 0;
    char *cl_header = strcasestr(req->headers, "Content-Length:");
    if (cl_header) {
        if (sscanf(cl_header + 15, "%zu", &content_len) != 1) {
            return NULL;
        }
    }
    
    // Safety limit to prevent memory exhaustion (e.g. 16MB max body)
    if (content_len > 16 * 1024 * 1024) {
        return NULL;
    }
    
    char *full_body = malloc(content_len + 1);
    if (!full_body) return NULL;
    
    size_t body_already_read = req->body_already_read;
    if (body_already_read > content_len) {
        body_already_read = content_len;
    }
    memcpy(full_body, req->body, body_already_read);
    size_t body_needed = content_len - body_already_read;
    size_t body_read_ptr = body_already_read;
    
    int retries = 0;
    const int max_retries = 1000;
    while (body_needed > 0 && retries++ < max_retries) {
        ssize_t n = coop_read(req->fd, full_body + body_read_ptr, body_needed);
        if (n <= 0) {
            free(full_body);
            return NULL;
        }
        body_read_ptr += n;
        body_needed -= n;
    }
    if (body_needed > 0) {
        free(full_body);
        return NULL;
    }
    full_body[content_len] = '\0';
    *out_len = content_len;
    return full_body;
}

static bool validate_json_body(int fd, const char *body) {
    const char *p = body;
    while (is_whitespace(*p)) p++;
    if (*p == '{' || *p == '[') {
        cJSON *json = cJSON_Parse(body);
        if (!json) {
            send_error_response(fd, ERR_INVALID_JSON, NULL);
            return false;
        }
        cJSON_Delete(json);
    }
    return true;
}

static void send_cas_mismatch_response(int fd, const char *actual_key, uint64_t expected_version) {
    RawValue *current_val = engine_get(global_db, actual_key);
    uint64_t current_version = current_val ? current_val->version : 0;

    cJSON *root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "status", "error");
    cJSON_AddStringToObject(root, "code", "VERSION_MISMATCH");
    cJSON_AddNullToObject(root, "data");
    
    cJSON *error_obj = cJSON_CreateObject();
    char msg_buf[256];
    snprintf(msg_buf, sizeof(msg_buf), "The version requested (%lu) does not match the current database live state.", (unsigned long)expected_version);
    cJSON_AddStringToObject(error_obj, "message", msg_buf);
    
    cJSON *details_obj = cJSON_CreateObject();
    cJSON_AddNumberToObject(details_obj, "current_version", (double)current_version);
    cJSON_AddNumberToObject(details_obj, "requested_version", (double)expected_version);
    cJSON_AddItemToObject(error_obj, "details", details_obj);
    
    cJSON_AddItemToObject(root, "error", error_obj);
    
    char *rendered = cJSON_PrintUnformatted(root);
    cJSON_Delete(root);

    char headers_resp[256];
    int h_len = snprintf(headers_resp, sizeof(headers_resp),
        "HTTP/1.1 412 Precondition Failed\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: %zu\r\n"
        "Connection: close\r\n"
        "\r\n",
        rendered ? strlen(rendered) : 0);
    size_t write_h_len = 0;
    if (h_len > 0) {
        write_h_len = ((size_t)h_len >= sizeof(headers_resp)) ? (sizeof(headers_resp) - 1) : (size_t)h_len;
    }
    coop_write(fd, headers_resp, write_h_len);
    if (rendered) {
        coop_write(fd, rendered, strlen(rendered));
        free(rendered);
    }
}

static void send_success_post_response(int fd, const char *actual_key, uint64_t expected_version) {
    RawValue *new_val = engine_get(global_db, actual_key);
    uint64_t new_version = new_val ? new_val->version : 1;

    cJSON *root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "status", "success");
    cJSON_AddStringToObject(root, "code", "OK");
    
    cJSON *data_obj = cJSON_CreateObject();
    cJSON_AddNumberToObject(data_obj, "version", (double)new_version);
    cJSON_AddNumberToObject(data_obj, "requested_version", (double)expected_version);
    cJSON_AddItemToObject(root, "data", data_obj);
    cJSON_AddNullToObject(root, "error");
    
    char *rendered = cJSON_PrintUnformatted(root);
    cJSON_Delete(root);

    char headers_resp[256];
    int h_len = snprintf(headers_resp, sizeof(headers_resp),
        "HTTP/1.1 200 OK\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: %zu\r\n"
        "Connection: close\r\n"
        "\r\n",
        rendered ? strlen(rendered) : 0);
    size_t write_h_len = 0;
    if (h_len > 0) {
        write_h_len = ((size_t)h_len >= sizeof(headers_resp)) ? (sizeof(headers_resp) - 1) : (size_t)h_len;
    }
    coop_write(fd, headers_resp, write_h_len);
    if (rendered) {
        coop_write(fd, rendered, strlen(rendered));
        free(rendered);
    }
}

static ValueType detect_value_type(const char *body, const char *path, bool *is_int_type) {
    char type_val[16];
    if (path && get_query_param(path, "type", type_val, sizeof(type_val))) {
        if (strcasecmp(type_val, "VAL_INT") == 0 || strcasecmp(type_val, "int") == 0) {
            *is_int_type = true;
            return VAL_INT;
        }
    }
    const char *p = body;
    while (is_whitespace(*p)) p++;
    if (*p == '{' || *p == '[') {
        return VAL_JSON_BLOB;
    }
    return VAL_STRING;
}

static void handle_crud_post(const RequestInfo *req) {
    size_t content_len = 0;
    char *cl_header = strcasestr(req->headers, "Content-Length:");
    if (cl_header) {
        size_t content_len_check = 0;
        if (sscanf(cl_header + 15, "%zu", &content_len_check) == 1) {
            if (content_len_check > 16 * 1024 * 1024) {
                send_error_response(req->fd, ERR_VALUE_TOO_LARGE, NULL);
                return;
            }
        }
    }

    char *full_body = read_request_body(req, &content_len);
    if (!full_body) {
        send_error_response(req->fd, ERR_BAD_REQUEST, NULL);
        return;
    }

    if (!validate_json_body(req->fd, full_body)) {
        free(full_body);
        return;
    }

    bool is_int_type = false;
    ValueType vtype = detect_value_type(full_body, req->path, &is_int_type);

    // CAS mode is driven by explicit parameters only; a bare substring
    // match would false-positive on keys/params merely containing "cas=".
    CasParams cas_params;
    bool cas_invalid = false;
    parse_cas_params(req->path, &cas_params, &cas_invalid);
    if (cas_invalid) {
        send_error_response(req->fd, ERR_BAD_REQUEST,
            "invalid cas/version parameter: use expected_version=<n> for CAS");
        free(full_body);
        return;
    }
    bool is_cas_request = cas_params.is_cas;
    uint64_t expected_version = cas_params.expected_version;

    int int_val = 0;
    void *put_data = full_body;
    size_t put_len = content_len + 1;

    if (is_int_type) {
        if (!is_valid_int32(full_body, &int_val)) {
            send_error_response(req->fd, ERR_INVALID_INTEGER, NULL);
            free(full_body);
            return;
        }
        vtype = VAL_INT;
        put_data = &int_val;
        put_len = sizeof(int);
    }

    bool success = false;
    if (is_cas_request) {
        success = engine_cas_put(global_db, req->actual_key, vtype, put_data, put_len, expected_version);
    } else {
        success = engine_put(global_db, req->actual_key, vtype, put_data, put_len);
    }
    free(full_body);

    if (is_cas_request && !success) {
        // Distinguish a genuine version conflict (412) from an internal write
        // failure (500): if the live version still matches what the client
        // expected, the CAS failed for a non-concurrency reason.
        RawValue *cur = engine_get(global_db, req->actual_key);
        bool mismatch = cur ? (cur->version != expected_version)
                            : (expected_version != 0);
        if (mismatch) {
            send_cas_mismatch_response(req->fd, req->actual_key, expected_version);
        } else {
            send_error_response(req->fd, ERR_INTERNAL_SERVER_ERROR, "conditional write failed");
        }
    } else if (!success) {
        send_error_response(req->fd, ERR_INTERNAL_SERVER_ERROR, "write failed");
    } else {
        send_success_post_response(req->fd, req->actual_key, expected_version);
    }
}

static void handle_bulk_get(const RequestInfo *req) {
    size_t content_len = 0;
    char *full_body = read_request_body(req, &content_len);
    if (!full_body) {
        send_error_response(req->fd, ERR_BAD_REQUEST, NULL);
        return;
    }

    cJSON *json = cJSON_Parse(full_body);
    if (!json) {
        send_error_response(req->fd, ERR_INVALID_JSON, NULL);
        free(full_body);
        return;
    }

    cJSON *keys = cJSON_GetObjectItemCaseSensitive(json, "keys");
    if (!keys || !cJSON_IsArray(keys)) {
        send_error_response(req->fd, ERR_BAD_REQUEST, "Missing or invalid 'keys' array");
        cJSON_Delete(json);
        free(full_body);
        return;
    }

    cJSON *root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "status", "success");
    cJSON_AddStringToObject(root, "code", "OK");

    cJSON *data_obj = cJSON_CreateObject();
    cJSON *results_arr = cJSON_CreateArray();

    int keys_size = cJSON_GetArraySize(keys);
    for (int i = 0; i < keys_size; i++) {
        cJSON *key_item = cJSON_GetArrayItem(keys, i);
        if (!key_item || !cJSON_IsString(key_item)) {
            continue;
        }
        const char *k_str = key_item->valuestring;
        cJSON *res_item = cJSON_CreateObject();
        cJSON_AddStringToObject(res_item, "key", k_str);

        if (strlen(k_str) > 255) {
            cJSON_AddStringToObject(res_item, "status", "error");
            cJSON_AddStringToObject(res_item, "code", "KEY_TOO_LONG");
            cJSON_AddItemToArray(results_arr, res_item);
            continue;
        }

        RawValue *val = engine_get(global_db, k_str);
        if (val) {
            cJSON_AddStringToObject(res_item, "status", "success");
            cJSON_AddNumberToObject(res_item, "version", (double)val->version);
            add_val_data_to_json(res_item, val);
        } else {
            cJSON_AddStringToObject(res_item, "status", "error");
            cJSON_AddStringToObject(res_item, "code", "KEY_NOT_FOUND");
            cJSON_AddStringToObject(res_item, "message", "key not found");
        }
        cJSON_AddItemToArray(results_arr, res_item);
    }

    cJSON_AddItemToObject(data_obj, "results", results_arr);
    cJSON_AddItemToObject(root, "data", data_obj);
    cJSON_AddNullToObject(root, "error");

    char *rendered = cJSON_PrintUnformatted(root);
    cJSON_Delete(root);
    cJSON_Delete(json);
    free(full_body);

    if (rendered) {
        char headers_resp[256];
        int h_len = snprintf(headers_resp, sizeof(headers_resp),
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: application/json\r\n"
            "Content-Length: %zu\r\n"
            "Connection: keep-alive\r\n"
            "\r\n", strlen(rendered));
        coop_write(req->fd, headers_resp, (size_t)h_len);
        coop_write(req->fd, rendered, strlen(rendered));
        free(rendered);
    }
}

static void handle_bulk_put(const RequestInfo *req) {
    size_t content_len = 0;
    char *full_body = read_request_body(req, &content_len);
    if (!full_body) {
        send_error_response(req->fd, ERR_BAD_REQUEST, NULL);
        return;
    }

    cJSON *json = cJSON_Parse(full_body);
    if (!json) {
        send_error_response(req->fd, ERR_INVALID_JSON, NULL);
        free(full_body);
        return;
    }

    cJSON *writes = cJSON_GetObjectItemCaseSensitive(json, "writes");
    if (!writes || !cJSON_IsArray(writes)) {
        send_error_response(req->fd, ERR_BAD_REQUEST, "Missing or invalid 'writes' array");
        cJSON_Delete(json);
        free(full_body);
        return;
    }

    cJSON *root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "status", "success");
    cJSON_AddStringToObject(root, "code", "OK");

    cJSON *data_obj = cJSON_CreateObject();
    cJSON *results_arr = cJSON_CreateArray();

    int writes_size = cJSON_GetArraySize(writes);
    for (int i = 0; i < writes_size; i++) {
        cJSON *write_item = cJSON_GetArrayItem(writes, i);
        if (!write_item || !cJSON_IsObject(write_item)) {
            continue;
        }

        cJSON *key_node = cJSON_GetObjectItemCaseSensitive(write_item, "key");
        cJSON *val_node = cJSON_GetObjectItemCaseSensitive(write_item, "value");
        if (!key_node || !cJSON_IsString(key_node) || !val_node) {
            continue;
        }

        const char *k_str = key_node->valuestring;
        if (strlen(k_str) > 255) {
            cJSON *res_item = cJSON_CreateObject();
            cJSON_AddStringToObject(res_item, "key", k_str);
            cJSON_AddStringToObject(res_item, "status", "error");
            cJSON_AddStringToObject(res_item, "code", "KEY_TOO_LONG");
            cJSON_AddItemToArray(results_arr, res_item);
            continue;
        }

        // Determine type
        ValueType vtype = VAL_STRING;
        cJSON *type_node = cJSON_GetObjectItemCaseSensitive(write_item, "type");
        if (type_node && cJSON_IsString(type_node)) {
            const char *t_str = type_node->valuestring;
            if (strcasecmp(t_str, "VAL_INT") == 0 || strcasecmp(t_str, "int") == 0) {
                vtype = VAL_INT;
            } else if (strcasecmp(t_str, "VAL_JSON_BLOB") == 0 || strcasecmp(t_str, "json") == 0) {
                vtype = VAL_JSON_BLOB;
            } else {
                vtype = VAL_STRING;
            }
        } else {
            // Auto detection
            if (cJSON_IsObject(val_node) || cJSON_IsArray(val_node)) {
                vtype = VAL_JSON_BLOB;
            } else if (cJSON_IsNumber(val_node)) {
                vtype = VAL_INT;
            } else {
                vtype = VAL_STRING;
            }
        }

        bool success = false;
        int int_val = 0;
        char *str_val = NULL;
        void *put_data = NULL;
        size_t put_len = 0;

        if (vtype == VAL_INT) {
            bool int_ok = false;
            if (cJSON_IsNumber(val_node)) {
                double d = val_node->valuedouble;
                if (d >= -2147483648.0 && d <= 2147483647.0 && d == (double)(int)d) {
                    int_val = (int)d;
                    int_ok = true;
                }
            } else if (cJSON_IsString(val_node) &&
                       is_valid_int32(val_node->valuestring, &int_val)) {
                int_ok = true;
            }
            if (!int_ok) {
                cJSON *res_item = cJSON_CreateObject();
                cJSON_AddStringToObject(res_item, "key", k_str);
                cJSON_AddStringToObject(res_item, "status", "error");
                cJSON_AddStringToObject(res_item, "code", "INVALID_INTEGER");
                cJSON_AddItemToArray(results_arr, res_item);
                continue;
            }
            put_data = &int_val;
            put_len = sizeof(int);
            success = engine_put(global_db, k_str, vtype, put_data, put_len);
        } else if (vtype == VAL_JSON_BLOB) {
            str_val = cJSON_PrintUnformatted(val_node);
            if (str_val) {
                put_data = str_val;
                put_len = strlen(str_val) + 1;
                success = engine_put(global_db, k_str, vtype, put_data, put_len);
            }
        } else {
            if (cJSON_IsString(val_node)) {
                str_val = strdup(val_node->valuestring);
            } else {
                str_val = cJSON_PrintUnformatted(val_node);
            }
            if (str_val) {
                put_data = str_val;
                put_len = strlen(str_val) + 1;
                success = engine_put(global_db, k_str, vtype, put_data, put_len);
            }
        }

        cJSON *res_item = cJSON_CreateObject();
        cJSON_AddStringToObject(res_item, "key", k_str);
        if (success) {
            cJSON_AddStringToObject(res_item, "status", "success");
            RawValue *new_val = engine_get(global_db, k_str);
            uint64_t new_version = new_val ? new_val->version : 1;
            cJSON_AddNumberToObject(res_item, "version", (double)new_version);
        } else {
            cJSON_AddStringToObject(res_item, "status", "error");
            cJSON_AddStringToObject(res_item, "code", "WRITE_FAILED");
        }
        cJSON_AddItemToArray(results_arr, res_item);

        if (str_val) {
            free(str_val);
        }
    }

    cJSON_AddItemToObject(data_obj, "results", results_arr);
    cJSON_AddItemToObject(root, "data", data_obj);
    cJSON_AddNullToObject(root, "error");

    char *rendered = cJSON_PrintUnformatted(root);
    cJSON_Delete(root);
    cJSON_Delete(json);
    free(full_body);

    if (rendered) {
        char headers_resp[256];
        int h_len = snprintf(headers_resp, sizeof(headers_resp),
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: application/json\r\n"
            "Content-Length: %zu\r\n"
            "Connection: keep-alive\r\n"
            "\r\n", strlen(rendered));
        coop_write(req->fd, headers_resp, (size_t)h_len);
        coop_write(req->fd, rendered, strlen(rendered));
        free(rendered);
    }
}

static void handle_bulk_delete(const RequestInfo *req) {
    size_t content_len = 0;
    char *full_body = read_request_body(req, &content_len);
    if (!full_body) {
        send_error_response(req->fd, ERR_BAD_REQUEST, NULL);
        return;
    }

    cJSON *json = cJSON_Parse(full_body);
    if (!json) {
        send_error_response(req->fd, ERR_INVALID_JSON, NULL);
        free(full_body);
        return;
    }

    cJSON *keys = cJSON_GetObjectItemCaseSensitive(json, "keys");
    if (!keys || !cJSON_IsArray(keys)) {
        send_error_response(req->fd, ERR_BAD_REQUEST, "Missing or invalid 'keys' array");
        cJSON_Delete(json);
        free(full_body);
        return;
    }

    cJSON *root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "status", "success");
    cJSON_AddStringToObject(root, "code", "OK");

    cJSON *data_obj = cJSON_CreateObject();
    cJSON *results_arr = cJSON_CreateArray();

    int keys_size = cJSON_GetArraySize(keys);
    for (int i = 0; i < keys_size; i++) {
        cJSON *key_item = cJSON_GetArrayItem(keys, i);
        if (!key_item || !cJSON_IsString(key_item)) {
            continue;
        }
        const char *k_str = key_item->valuestring;
        cJSON *res_item = cJSON_CreateObject();
        cJSON_AddStringToObject(res_item, "key", k_str);

        if (strlen(k_str) > 255) {
            cJSON_AddStringToObject(res_item, "status", "error");
            cJSON_AddStringToObject(res_item, "code", "KEY_TOO_LONG");
            cJSON_AddItemToArray(results_arr, res_item);
            continue;
        }

        // Check if exists first
        if (engine_exists(global_db, k_str)) {
            bool success = engine_delete(global_db, k_str);
            if (success) {
                cJSON_AddStringToObject(res_item, "status", "success");
            } else {
                cJSON_AddStringToObject(res_item, "status", "error");
                cJSON_AddStringToObject(res_item, "code", "DELETE_FAILED");
            }
        } else {
            cJSON_AddStringToObject(res_item, "status", "error");
            cJSON_AddStringToObject(res_item, "code", "KEY_NOT_FOUND");
            cJSON_AddStringToObject(res_item, "message", "key not found");
        }
        cJSON_AddItemToArray(results_arr, res_item);
    }

    cJSON_AddItemToObject(data_obj, "results", results_arr);
    cJSON_AddItemToObject(root, "data", data_obj);
    cJSON_AddNullToObject(root, "error");

    char *rendered = cJSON_PrintUnformatted(root);
    cJSON_Delete(root);
    cJSON_Delete(json);
    free(full_body);

    if (rendered) {
        char headers_resp[256];
        int h_len = snprintf(headers_resp, sizeof(headers_resp),
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: application/json\r\n"
            "Content-Length: %zu\r\n"
            "Connection: keep-alive\r\n"
            "\r\n", strlen(rendered));
        coop_write(req->fd, headers_resp, (size_t)h_len);
        coop_write(req->fd, rendered, strlen(rendered));
        free(rendered);
    }
}

static void dispatch_request(int fd, const char *method, const char *path, char *actual_key, const char *headers, const char *body, size_t body_already_read) {
    bool is_delete = false;
    char *qmark = strchr(actual_key, '?');
    if (qmark) {
        char del_val[8];
        is_delete = get_query_param(path, "delete", del_val, sizeof(del_val)) &&
                    strcmp(del_val, "true") == 0;
        *qmark = '\0';
    }

    if (actual_key[0] == '\0') {
        if (strcmp(method, "GET") == 0) {
            handle_root_endpoint(fd);
        } else {
            send_error_response(fd, ERR_METHOD_NOT_ALLOWED, NULL);
        }
    } else if (strcmp(actual_key, "stats") == 0) {
        if (strcmp(method, "GET") == 0) {
            handle_stats_endpoint(fd);
        } else {
            send_error_response(fd, ERR_METHOD_NOT_ALLOWED, NULL);
        }
    } else if (strcmp(actual_key, "metrics") == 0) {
        if (strcmp(method, "GET") == 0) {
            handle_metrics_endpoint(fd);
        } else {
            send_error_response(fd, ERR_METHOD_NOT_ALLOWED, NULL);
        }
    } else if (strncmp(actual_key, "exists/", 7) == 0) {
        if (strcmp(method, "GET") == 0) {
            handle_exists_endpoint(fd, actual_key + 7);
        } else {
            send_error_response(fd, ERR_METHOD_NOT_ALLOWED, NULL);
        }
    } else if (strcmp(actual_key, "query") == 0 || strncmp(actual_key, "query/", 6) == 0) {
        if (strcmp(method, "GET") == 0) {
            handle_query_endpoint(fd, path, actual_key);
        } else {
            send_error_response(fd, ERR_BAD_REQUEST, NULL);
        }
    } else if (strcmp(actual_key, "bulk/get") == 0) {
        if (strcmp(method, "POST") == 0) {
            RequestInfo req = {
                .fd = fd,
                .headers = headers,
                .path = path,
                .actual_key = actual_key,
                .body = body,
                .body_already_read = body_already_read
            };
            handle_bulk_get(&req);
        } else {
            send_error_response(fd, ERR_METHOD_NOT_ALLOWED, NULL);
        }
    } else if (strcmp(actual_key, "bulk/put") == 0) {
        if (strcmp(method, "POST") == 0) {
            RequestInfo req = {
                .fd = fd,
                .headers = headers,
                .path = path,
                .actual_key = actual_key,
                .body = body,
                .body_already_read = body_already_read
            };
            handle_bulk_put(&req);
        } else {
            send_error_response(fd, ERR_METHOD_NOT_ALLOWED, NULL);
        }
    } else if (strcmp(actual_key, "bulk/delete") == 0) {
        if (strcmp(method, "POST") == 0) {
            RequestInfo req = {
                .fd = fd,
                .headers = headers,
                .path = path,
                .actual_key = actual_key,
                .body = body,
                .body_already_read = body_already_read
            };
            handle_bulk_delete(&req);
        } else {
            send_error_response(fd, ERR_METHOD_NOT_ALLOWED, NULL);
        }
    } else {
        if (strcmp(method, "GET") == 0) {
            handle_crud_get(fd, actual_key, is_delete);
        } else if (strcmp(method, "POST") == 0 || strcmp(method, "PUT") == 0) {
            RequestInfo req = {
                .fd = fd,
                .headers = headers,
                .path = path,
                .actual_key = actual_key,
                .body = body,
                .body_already_read = body_already_read
            };
            handle_crud_post(&req);
        } else if (strcmp(method, "DELETE") == 0) {
            handle_crud_delete(fd, actual_key);
        } else {
            send_error_response(fd, ERR_METHOD_NOT_ALLOWED, NULL);
        }
    }
}

static void http_handler(void *arg) {
    int fd = (int)(intptr_t)arg;
    char req_buf[8192];
    size_t req_len = 0;
    bool keep_alive = true;
    
    while (keep_alive && keep_running) {
        // Read headers (up to double CRLF). Check for a complete header block
        // before reading: pipelined requests may already be fully buffered.
        while (1) {
            if (req_len >= sizeof(req_buf) - 1) {
                keep_alive = false;
                goto cleanup;
            }
            if (req_len > 0 && strstr(req_buf, "\r\n\r\n")) {
                break;
            }
            // Read incoming data asynchronously
            ssize_t n = coop_read(fd, req_buf + req_len, sizeof(req_buf) - 1 - req_len);
            if (n <= 0) {
                goto cleanup;
            }
            req_len += n;
            req_buf[req_len] = '\0';
            
            if (strstr(req_buf, "\r\n\r\n")) {
                break;
            }
        }
        
        char *double_crlf = strstr(req_buf, "\r\n\r\n");
        if (!double_crlf) goto cleanup;
        
        *double_crlf = '\0';
        char *headers = req_buf;
        char *body = double_crlf + 4;

        // Parse Content-Length up front: only bytes that belong to THIS
        // request's body may be counted as already-read. Anything beyond it
        // is a pipelined next request and must be left in req_buf.
        size_t content_len = 0;
        char *cl_header = strcasestr(headers, "Content-Length:");
        if (cl_header) {
            sscanf(cl_header + 15, "%zu", &content_len);
        }
        size_t trailing_bytes = (req_buf + req_len) - body;
        size_t body_already_read = trailing_bytes < content_len ? trailing_bytes : content_len;
        
        #define METHOD_LIMIT 15
        #define PATH_LIMIT 2048
        char method[METHOD_LIMIT + 1] = {0};
        char path[PATH_LIMIT + 1] = {0};
        if (sscanf(headers, "%15s %2048s", method, path) != 2) {
            goto cleanup;
        }
        
        // Parse Connection header to check for keep-alive
        char *conn_hdr = strcasestr(headers, "Connection:");
        if (conn_hdr) {
            char conn_val[32] = {0};
            if (sscanf(conn_hdr + 11, "%31s", conn_val) == 1) {
                if (strcasecmp(conn_val, "close") == 0) {
                    keep_alive = false;
                } else if (strcasecmp(conn_val, "keep-alive") == 0) {
                    keep_alive = true;
                }
            }
        } else {
            // HTTP/1.1 defaults to keep-alive
            keep_alive = true;
        }
        
        const char *key = path;
        size_t path_len = strlen(path);
        if (path_len > 0 && key[0] == '/') {
            key++;
        }
        
        if (strlen(key) > 255) {
            send_error_response(fd, ERR_KEY_TOO_LONG, NULL);
            goto cleanup;
        }
        
        char actual_key[256];
        strncpy(actual_key, key, sizeof(actual_key) - 1);
        actual_key[sizeof(actual_key) - 1] = '\0';
        
        if (!authenticate_request(headers, fd)) {
            goto cleanup;
        }

        // Chunked transfer encoding is not supported: reject before misreading
        // the body as a second request.
        if (strcasestr(headers, "Transfer-Encoding:")) {
            send_error_response(fd, ERR_LENGTH_REQUIRED, NULL);
            goto cleanup;
        }
        
        // If there's body content, wait for it to be fully read before dispatching
        if (content_len > body_already_read) {
            size_t needed = content_len - body_already_read;
            if (req_len + needed < sizeof(req_buf)) {
                // Read body directly into req_buf if it fits
                int retries = 0;
                while (needed > 0 && retries++ < 1000) {
                    ssize_t n = coop_read(fd, req_buf + req_len, needed);
                    if (n <= 0) goto cleanup;
                    req_len += n;
                    needed -= n;
                }
                req_buf[req_len] = '\0';
                body_already_read = content_len;
            }
        }
        
        dispatch_request(fd, method, path, actual_key, headers, body, body_already_read);
        
        // If keeping connection alive, shift remaining unparsed data (if any) to the start of req_buf
        if (keep_alive) {
            size_t parsed_bytes = (body + body_already_read) - req_buf;
            if (req_len > parsed_bytes) {
                size_t remaining = req_len - parsed_bytes;
                memmove(req_buf, req_buf + parsed_bytes, remaining);
                req_len = remaining;
                req_buf[req_len] = '\0';
            } else {
                req_len = 0;
                req_buf[0] = '\0';
            }
        }
    }

cleanup:
    epoll_ctl(epfd, EPOLL_CTL_DEL, fd, NULL);
    close(fd);
    if (current_coro) {
        current_coro->active = false;
        current_coro->fd = -1;
    }
}

static void handle_server_overloaded(int cfd) {
    const char *resp =
        "HTTP/1.1 503 Service Unavailable\r\n"
        "Content-Type: text/plain\r\n"
        "Content-Length: 47\r\n"
        "Connection: close\r\n\r\n"
        "503 Service Unavailable: Server is overloaded.";
    // coop_write yields the coroutine while the socket is backed up instead
    // of busy-looping and starving every other connection.
    coop_write(cfd, resp, strlen(resp));
    close(cfd);
}

static inline bool handle_accept_retry(int lfd) {
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
        if (update_epoll(lfd, EPOLLIN | EPOLLONESHOT, current_coro) == 0) {
            yield();
        }
        return true;
    }
    return false;
}

static void accept_loop(void *arg) {
    int lfd = *(int*)arg;
    while (keep_running) {
        // The accept coroutine lives for the server's lifetime; keep its
        // absolute deadline rolling so coop_write in handle_server_overloaded
        // isn't cut off by a stale spawn-time deadline.
        if (current_coro) {
            current_coro->abs_deadline_ms = now_ms() + abs_timeout_ms;
        }
        int cfd = accept(lfd, NULL, NULL);
        if (cfd < 0) {
            if (!handle_accept_retry(lfd)) {
                usleep(500);
            }
            continue;
        }
        
        set_nonblocking(cfd);
        Coro *c = spawn_coro(http_handler, (void*)(intptr_t)cfd);
        if (c) {
            c->fd = cfd;
            struct epoll_event ev;
            ev.events = EPOLLIN | EPOLLONESHOT;
            ev.data.ptr = c;
            epoll_ctl(epfd, EPOLL_CTL_ADD, cfd, &ev);
        } else {
            handle_server_overloaded(cfd);
        }
    }
}

static void handle_shutdown_signal(int sig) {
    (void)sig;
    keep_running = false;
}

static void autotune_resources() {
    long long free_ram = get_free_memory();
    if (free_ram < 0) {
        free_ram = 0;
    }
    
    // Allocate up to 80% of startup free RAM for coroutine stacks
    if (STACK_SIZE > 0 && free_ram < (long long)(INT_MAX / 0.8 * STACK_SIZE)) {
        max_allowed_coros = (int)((free_ram * 0.8) / STACK_SIZE);
    } else {
        max_allowed_coros = 65536;
    }
    if (max_allowed_coros < 1024) {
        max_allowed_coros = 1024;
    }
    printf("[System] Auto-tuned resource limits based on free RAM:\n");
    printf("  Initial free RAM detected: %.2f MB\n", free_ram / (1024.0 * 1024.0));
    printf("  Max concurrent coroutines: %d\n", max_allowed_coros);
}

static bool parse_bool_env(const char *name) {
    const char *val = getenv(name);
    if (!val) return false;
    return (strcmp(val, "1") == 0 || strcasecmp(val, "true") == 0 || strcasecmp(val, "yes") == 0);
}

static void generate_random_api_key(uint8_t *rand_bytes, size_t len) {
    int urandom_fd = open("/dev/urandom", O_RDONLY);
    bool success = false;
    if (urandom_fd >= 0) {
        success = (read(urandom_fd, rand_bytes, len) == (ssize_t)len);
        close(urandom_fd);
    }
    if (!success) {
        srand(time(NULL));
        for (size_t i = 0; i < len; i++) {
            rand_bytes[i] = rand() & 0xFF;
        }
    }
}

static void configure_auth(const char *api_key) {
    if (!global_auth_enabled) {
        printf("[Auth] Authentication is disabled by default.\n");
        return;
    }
    if (!api_key || strlen(api_key) == 0) {
        uint8_t rand_bytes[16];
        generate_random_api_key(rand_bytes, sizeof(rand_bytes));
        for (int i = 0; i < 16; i++) {
            size_t offset = i * 2;
            snprintf(global_api_key + offset, sizeof(global_api_key) - offset, "%02x", rand_bytes[i]);
        }
        printf("[Auth] Generated API Key: %s\n", global_api_key);
    } else {
        strncpy(global_api_key, api_key, sizeof(global_api_key) - 1);
        global_api_key[sizeof(global_api_key) - 1] = '\0';
        printf("[Auth] API Key configured from environment variable.\n");
    }
}

static int setup_listener_socket(int port) {
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0) {
        perror("socket");
        return -1;
    }

    int opt = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    set_nonblocking(lfd);

    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port = htons(port),
        .sin_addr.s_addr = INADDR_ANY
    };

    if (bind(lfd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(lfd);
        return -1;
    }

    if (listen(lfd, 1024) < 0) {
        perror("listen");
        close(lfd);
        return -1;
    }

    return lfd;
}

static inline void destroy_inactive_coro(Coro *c) {
    if (!c->active) {
        free_coro(c);
        __atomic_fetch_sub(&active_coro_count, 1, __ATOMIC_RELEASE);
    }
}

static inline void schedule_active_event(Coro *c) {
    if (c && c->active) {
        enqueue_ready(c);
    }
}

static void run_scheduler_tick(struct epoll_event *events) {
    Coro *c;
    while ((c = dequeue_ready()) != NULL) {
        current_coro = c;
#if ASAN_ANNOTATE_FIBERS
        __sanitizer_start_switch_fiber(&c->sched_fake_stack, c->stack, STACK_SIZE);
#endif
        swapcontext(&sched_ctx, &c->ctx);
#if ASAN_ANNOTATE_FIBERS
        __sanitizer_finish_switch_fiber(c->coro_fake_stack, NULL, NULL);
#endif
        destroy_inactive_coro(c);
    }

    // Idle-connection sweeper: force-close sockets whose coroutine has been
    // blocked for too long (slowloris / dead-peer protection). shutdown()
    // wakes the blocked read with an error, so the handler cleans itself up.
    static int64_t last_sweep_ms = 0;
    int64_t now = now_ms();
    if (now - last_sweep_ms >= 1000) {
        last_sweep_ms = now;
        Coro *sc = all_coros_head;
        while (sc != NULL) {
            Coro *sc_next = sc->global_next;
            if (sc->active && sc->fd >= 0 && !sc->in_ready_queue && now > sc->idle_deadline_ms) {
                shutdown(sc->fd, SHUT_RDWR);
            }
            sc = sc_next;
        }
    }

    int timeout = ready_head ? 0 : 1;
    int nfds = epoll_wait(epfd, events, 64, timeout);
    for (int i = 0; i < nfds; i++) {
        schedule_active_event((Coro*)events[i].data.ptr);
    }
}

static int setup_database_core() {
    const char *wal_file = getenv("WAL_FILE_PATH");
    if (!wal_file) {
        wal_file = "storage_ledger.wal";
    }
    wal_register_yield_callback(coop_sched_yield);
    global_db = engine_init(wal_file);
    if (!global_db) {
        fprintf(stderr, "Critical: Could not initialize database core.\n");
        return -1;
    }
    epfd = epoll_create1(0);
    if (epfd == -1) {
        perror("epoll_create1");
        engine_shutdown(global_db);
        return -1;
    }
    return 0;
}

static int get_configured_port() {
    const char *port_env = getenv("PORT");
    int port = port_env ? atoi(port_env) : 8080;
    if (port <= 0 || port > 65535) {
        fprintf(stderr, "Invalid PORT: %s, falling back to 8080\n", port_env ? port_env : "NULL");
        port = 8080;
    }
    return port;
}

static int run_worker() {
    printf("--- zeta_db Booting (HTTP Mode) ---\n");

    // Writing to a socket closed by the peer raises SIGPIPE; ignore it so
    // coop_write sees EPIPE and handles the error instead of killing the
    // whole process.
    signal(SIGPIPE, SIG_IGN);

    // Connection timeout configuration (minimums keep the server reachable)
    idle_timeout_ms = env_long("IDLE_TIMEOUT_MS", 30000);
    abs_timeout_ms = env_long("MAX_CONNECTION_MS", 600000);
    if (idle_timeout_ms < 100) idle_timeout_ms = 100;
    if (abs_timeout_ms < idle_timeout_ms) abs_timeout_ms = idle_timeout_ms;

    autotune_resources();

    if (setup_database_core() < 0) {
        return EXIT_FAILURE;
    }

    int port = get_configured_port();
    global_auth_enabled = parse_bool_env("ENABLE_AUTH");
    configure_auth(getenv("API_KEY"));

    int lfd = setup_listener_socket(port);
    if (lfd < 0) {
        close(epfd);
        engine_shutdown(global_db);
        return EXIT_FAILURE;
    }

    printf("[System] Engine is live on port %d. Press Ctrl+C to shutdown gracefully.\n", port);

    spawn_coro(accept_loop, &lfd);

    struct epoll_event events[64];
    while (keep_running) {
        run_scheduler_tick(events);
    }

    printf("\n[System] Shutdown signal received. Closing engine...\n");
    close(lfd);
    close(epfd);
    engine_shutdown(global_db);

    // Free all remaining coroutines to prevent memory leaks
    Coro *curr = all_coros_head;
    while (curr) {
        Coro *next = curr->global_next;
        free(curr);
        curr = next;
    }
    all_coros_head = NULL;

    printf("[System] Cleanup complete. Goodbye.\n");

    return EXIT_SUCCESS;
}

static volatile pid_t worker_pid = -1;
static volatile bool master_keep_running = true;

static void master_signal_handler(int sig) {
    master_keep_running = false;
    if (worker_pid > 0) {
        kill(worker_pid, sig);
    }
}

typedef enum {
    WORKER_ACTION_STOP,
    WORKER_ACTION_RESTART
} WorkerAction;

static int consecutive_failures = 0;

static WorkerAction monitor_worker_status(pid_t dead_pid, int status, int lived_seconds) {
    if (!master_keep_running) {
        printf("[Master] Supervisor shutting down. Exiting.\n");
        return WORKER_ACTION_STOP;
    }

    if (WIFEXITED(status)) {
        int exit_code = WEXITSTATUS(status);
        printf("[Master] Worker (PID: %d) exited with status %d\n", dead_pid, exit_code);
        if (exit_code == EXIT_SUCCESS) {
            printf("[Master] Worker exited gracefully. Supervisor exiting.\n");
            return WORKER_ACTION_STOP;
        }
    } else if (WIFSIGNALED(status)) {
        int sig = WTERMSIG(status);
        printf("[Master] Worker (PID: %d) killed by signal %d (%s)\n", dead_pid, sig, strsignal(sig));
    }

    // A worker that ran for a while counts as a healthy restart; a worker dying
    // immediately (config error, port conflict) backs off exponentially and the
    // supervisor gives up instead of spinning forever.
    if (lived_seconds >= 60) {
        consecutive_failures = 0;
    } else {
        consecutive_failures++;
    }
    if (consecutive_failures > 10) {
        fprintf(stderr, "[Master] Worker failed %d times in a row without staying up for a minute. Giving up.\n",
                consecutive_failures);
        return WORKER_ACTION_STOP;
    }

    int shift = consecutive_failures - 1;
    if (shift > 5) shift = 5; // cap backoff at 32s
    int delay_ms = 1000 << shift;
    printf("[Master] Worker down! Restarting in %d ms (failure streak: %d)...\n",
           delay_ms, consecutive_failures);
    usleep((useconds_t)delay_ms * 1000);
    return WORKER_ACTION_RESTART;
}

static int run_master_loop() {
    printf("[Master] Supervisor process started (PID: %d)\n", getpid());

    while (master_keep_running) {
        pid_t pid = fork();
        if (pid < 0) {
            perror("[Master] Fork failed");
            sleep(1);
            continue;
        }

        if (pid == 0) {
            // Child process: set environment variable and run the worker logic
            setenv("ZETA_WORKER", "1", 1);
            signal(SIGINT, handle_shutdown_signal);
            signal(SIGTERM, handle_shutdown_signal);
            exit(run_worker());
        }

        worker_pid = pid;
        printf("[Master] Spawned worker process (PID: %d)\n", pid);

        int64_t start_ms = now_ms();
        int status;
        pid_t dead_pid = waitpid(pid, &status, 0);
        worker_pid = -1;
        int lived_seconds = (int)((now_ms() - start_ms) / 1000);

        if (dead_pid > 0) {
            if (monitor_worker_status(dead_pid, status, lived_seconds) == WORKER_ACTION_STOP) {
                break;
            }
        }
    }
    return EXIT_SUCCESS;
}

int main(int argc, char **argv) {
    (void)argc;
    (void)argv;
    setvbuf(stdout, NULL, _IONBF, 0);

    const char *is_worker = getenv("ZETA_WORKER");
    if (is_worker && strcmp(is_worker, "1") == 0) {
        signal(SIGINT, handle_shutdown_signal);
        signal(SIGTERM, handle_shutdown_signal);
        return run_worker();
    }

    signal(SIGINT, master_signal_handler);
    signal(SIGTERM, master_signal_handler);

    return run_master_loop();
}

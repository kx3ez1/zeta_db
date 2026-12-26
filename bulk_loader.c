#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <poll.h>
#include <time.h>
#include <pthread.h>
#include <stdbool.h>
#include <signal.h>
#include <limits.h>

static volatile bool keep_running = true;

static void handle_sigint(int sig) {
    (void)sig;
    keep_running = false;
}

#define DEFAULT_HOST "127.0.0.1"
#define DEFAULT_PORT 8080
#define DEFAULT_NUM_REQS 100000
#define DEFAULT_CONCURRENCY 128
#define DEFAULT_THREADS 4

typedef struct {
    const char *host;
    int port;
    int total_requests;
    int concurrency;
    const char *api_key;
    int thread_id;
    int start_index;
    int end_index;
    
    // Stats output
    int success_count;
    int failure_count;
    int timeout_count;
    int conn_error_count;
    int http_error_count;
    volatile bool finished;
} ThreadArg;

typedef enum {
    STATE_UNUSED = 0,
    STATE_CONNECTING,
    STATE_WRITING,
    STATE_READING,
    STATE_DONE
} ConnState;

#define REQ_BUF_SIZE 512
#define RESP_BUF_SIZE 1024
#define CONN_TIMEOUT_SECS 5.0
#define POLL_TIMEOUT_MS 100

typedef struct {
    int fd;
    ConnState state;
    int key_index;
    char request_buf[REQ_BUF_SIZE];
    size_t request_len;
    size_t bytes_sent;
    char response_buf[RESP_BUF_SIZE];
    size_t bytes_received;
    struct timespec start_time;
} ConnSlot;

// Helper to set socket to non-blocking
static int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

#define LOG_BUFFER_MAX 16384
static char log_buffer[LOG_BUFFER_MAX];
static int log_buffer_len = 0;
static pthread_mutex_t log_mutex = PTHREAD_MUTEX_INITIALIZER;

static void flush_log_buffer_locked() {
    if (log_buffer_len > 0) {
        FILE *f = fopen("bulk_loader_failures.log", "a");
        if (f) {
            if (fwrite(log_buffer, 1, (size_t)log_buffer_len, f) < (size_t)log_buffer_len) {
                fprintf(stderr, "Warning: Failed to write complete log buffer\n");
            }
            fclose(f);
        }
        log_buffer_len = 0;
    }
}

static void flush_log_buffer() {
    pthread_mutex_lock(&log_mutex);
    flush_log_buffer_locked();
    pthread_mutex_unlock(&log_mutex);
}

static const char* get_friendly_error(int err, char *buf, size_t buf_len) {
    if (err == ECONNREFUSED) {
        return "Server rejected connection (Server Overloaded / Unavailable)";
    } else if (err == ECONNRESET) {
        return "Connection reset by peer (Server Overloaded / Closed Connection)";
    } else if (err == EPIPE) {
        return "Broken pipe (Server closed connection)";
    } else if (err == ETIMEDOUT) {
        return "Connection timed out";
    } else if (err != 0) {
#if defined(__GLIBC__) && defined(_GNU_SOURCE)
        return strerror_r(err, buf, buf_len);
#else
        if (strerror_r(err, buf, buf_len) == 0) {
            return buf;
        }
        snprintf(buf, buf_len, "Unknown error %d", err);
        return buf;
#endif
    }
    return "Unknown connection/socket error";
}

static void log_failure(int key_index, int status_code, const char *reason, const char *response) {
    pthread_mutex_lock(&log_mutex);
    
    time_t now = time(NULL);
    char time_str[64];
    struct tm tm_info_buf;
    struct tm *tm_info = localtime_r(&now, &tm_info_buf);
    if (tm_info) {
        strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S", tm_info);
    } else {
        strncpy(time_str, "N/A", sizeof(time_str) - 1);
        time_str[sizeof(time_str) - 1] = '\0';
    }
    
    char entry[2048];
    int entry_len = snprintf(entry, sizeof(entry), "[%s] Key: %d | Status: %d | Reason: %s\n", time_str, key_index, status_code, reason);
    if (entry_len >= (int)sizeof(entry)) {
        entry_len = (int)sizeof(entry) - 1;
    }
    if (response && strlen(response) > 0 && entry_len < (int)sizeof(entry) - 1) {
        int remaining = (int)sizeof(entry) - entry_len;
        int extra = snprintf(entry + entry_len, remaining, "Response:\n%s\n--------------------------------------------------\n", response);
        if (extra >= remaining) {
            entry_len = (int)sizeof(entry) - 1;
        } else if (extra > 0) {
            entry_len += extra;
        }
    }
    
    if (log_buffer_len + entry_len >= LOG_BUFFER_MAX) {
        flush_log_buffer_locked();
    }
    
    if (entry_len >= LOG_BUFFER_MAX) {
        FILE *f = fopen("bulk_loader_failures.log", "a");
        if (f) {
            if (fwrite(entry, 1, (size_t)entry_len, f) < (size_t)entry_len) {
                fprintf(stderr, "Warning: Failed to write log entry\n");
            }
            fclose(f);
        }
    } else {
        int remaining = LOG_BUFFER_MAX - log_buffer_len - 1; // Leave room for safe null-terminator
        int to_copy = (entry_len < remaining) ? entry_len : remaining;
        if (to_copy > 0) {
            memcpy(log_buffer + log_buffer_len, entry, to_copy);
            log_buffer_len += to_copy;
            log_buffer[log_buffer_len] = '\0';
        }
    }
    
    pthread_mutex_unlock(&log_mutex);
}

// Function performed by each loader thread
static void* loader_thread_fn(void *arg) {
    ThreadArg *targ = (ThreadArg*)arg;
    int start = targ->start_index;
    int end = targ->end_index;
    int max_concurrency = targ->concurrency;
    char friendly_buf[256];
    
    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(targ->port);
    if (inet_pton(AF_INET, targ->host, &server_addr.sin_addr) <= 0) {
        fprintf(stderr, "[Thread %d] Invalid address/ Address not supported\n", targ->thread_id);
        pthread_exit(NULL);
        return NULL;
    }

    ConnSlot *slots = calloc((size_t)max_concurrency, sizeof(ConnSlot));
    struct pollfd *pfds = calloc((size_t)max_concurrency, sizeof(struct pollfd));
    if (!slots || !pfds) {
        fprintf(stderr, "[Thread %d] Failed to allocate memory for concurrency slots or pfds\n", targ->thread_id);
        free(slots);
        free(pfds);
        pthread_exit(NULL);
        return NULL;
    }
    
    int current_key = start;
    int active_conns = 0;
    
    while (keep_running && (current_key < end || active_conns > 0)) {
        // Fill up empty slots with new connections
        for (int i = 0; i < max_concurrency && current_key < end; i++) {
            if (slots[i].state == STATE_UNUSED) {
                int fd = socket(AF_INET, SOCK_STREAM, 0);
                if (fd < 0) {
                    continue;
                }
                
                if (set_nonblocking(fd) < 0) {
                    close(fd);
                    continue;
                }
                
                // Initialize slot
                slots[i].fd = fd;
                slots[i].state = STATE_CONNECTING;
                slots[i].key_index = current_key;
                slots[i].bytes_sent = 0;
                slots[i].bytes_received = 0;
                clock_gettime(CLOCK_MONOTONIC, &slots[i].start_time);
                
                // Construct payload
                char body[128];
                int body_len = snprintf(body, sizeof(body), "{\"id\":%d,\"metric\":%lld}", current_key, (long long)current_key * 7);
                if (body_len >= (int)sizeof(body)) {
                    body_len = (int)sizeof(body) - 1;
                }
                
                // Construct request with optional API Key header
                char auth_header[256] = "";
                if (targ->api_key) {
                    int auth_len = snprintf(auth_header, sizeof(auth_header), "X-API-Key: %s\r\n", targ->api_key);
                    if (auth_len >= (int)sizeof(auth_header)) {
                        auth_header[sizeof(auth_header) - 1] = '\0';
                    }
                }
                
                int req_len_written = snprintf(slots[i].request_buf, sizeof(slots[i].request_buf),
                    "POST /key_%d HTTP/1.1\r\n"
                    "Host: %s:%d\r\n"
                    "Content-Type: application/json\r\n"
                    "Content-Length: %d\r\n"
                    "%s"
                    "Connection: close\r\n\r\n"
                    "%s",
                    current_key, targ->host, targ->port, body_len, auth_header, body);
                
                if (req_len_written < 0 || (size_t)req_len_written >= sizeof(slots[i].request_buf)) {
                    close(fd);
                    slots[i].state = STATE_UNUSED;
                    targ->failure_count++;
                    targ->conn_error_count++;
                    log_failure(current_key, 0, "Request too large", NULL);
                    current_key++;
                    continue;
                }
                slots[i].request_len = (size_t)req_len_written;
                
                int ret = connect(fd, (struct sockaddr*)&server_addr, sizeof(server_addr));
                if (ret < 0) {
                    if (errno != EINPROGRESS) {
                        close(fd);
                        slots[i].state = STATE_UNUSED;
                        targ->failure_count++;
                        targ->conn_error_count++;
                        log_failure(current_key, 0, get_friendly_error(errno, friendly_buf, sizeof(friendly_buf)), NULL);
                        current_key++;
                        continue;
                    }
                } else {
                    // Instantly connected
                    slots[i].state = STATE_WRITING;
                }
                
                active_conns++;
                current_key++;
            }
        }
        
        if (active_conns == 0) {
            break;
        }
        
        // Build pollfd structures
        for (int i = 0; i < max_concurrency; i++) {
            if (slots[i].state != STATE_UNUSED) {
                pfds[i].fd = slots[i].fd;
                if (slots[i].state == STATE_CONNECTING || slots[i].state == STATE_WRITING) {
                    pfds[i].events = POLLOUT;
                } else if (slots[i].state == STATE_READING) {
                    pfds[i].events = POLLIN;
                }
                pfds[i].revents = 0;
            } else {
                pfds[i].fd = -1;
                pfds[i].events = 0;
                pfds[i].revents = 0;
            }
        }
        
        int poll_ret = poll(pfds, (nfds_t)max_concurrency, 100);
        if (poll_ret < 0) {
            if (errno == EINTR) continue;
            break;
        }
        
        // Process active slots
        for (int i = 0; i < max_concurrency; i++) {
            if (slots[i].state == STATE_UNUSED) continue;
            
            // Check connection/request timeout (5 seconds)
            struct timespec now;
            clock_gettime(CLOCK_MONOTONIC, &now);
            double elapsed = (now.tv_sec - slots[i].start_time.tv_sec) + 
                             (now.tv_nsec - slots[i].start_time.tv_nsec) / 1e9;
            if (elapsed > CONN_TIMEOUT_SECS) {
                close(slots[i].fd);
                slots[i].state = STATE_UNUSED;
                targ->failure_count++;
                targ->timeout_count++;
                log_failure(slots[i].key_index, 0, "Request Timeout", NULL);
                active_conns--;
                continue;
            }
            
            int fd = slots[i].fd;
            short revents = pfds[i].revents;
            
            if (revents & (POLLERR | POLLHUP | POLLNVAL)) {
                if (slots[i].state == STATE_READING && (revents & POLLIN)) {
                    // Defer error handling to read() to parse any remaining data
                } else {
                    int err = 0;
                    socklen_t len = sizeof(err);
                    const char *friendly = "Server rejected connection or is unavailable";
                    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) == 0 && err != 0) {
                        friendly = get_friendly_error(err, friendly_buf, sizeof(friendly_buf));
                    }
                    close(fd);
                    slots[i].state = STATE_UNUSED;
                    targ->failure_count++;
                    targ->conn_error_count++;
                    log_failure(slots[i].key_index, 0, friendly, NULL);
                    active_conns--;
                    continue;
                }
            }
            
            if (slots[i].state == STATE_CONNECTING) {
                if (revents & POLLOUT) {
                    int err = 0;
                    socklen_t len = sizeof(err);
                    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) < 0 || err != 0) {
                        const char *friendly = "Server rejected connection or is unavailable";
                        if (err != 0) {
                            friendly = get_friendly_error(err, friendly_buf, sizeof(friendly_buf));
                        }
                        close(fd);
                        slots[i].state = STATE_UNUSED;
                        targ->failure_count++;
                        targ->conn_error_count++;
                        log_failure(slots[i].key_index, 0, friendly, NULL);
                        active_conns--;
                        continue;
                    }
                    slots[i].state = STATE_WRITING;
                }
            }
            
            if (slots[i].state == STATE_WRITING) {
                if (revents & POLLOUT) {
                    size_t remaining = slots[i].request_len - slots[i].bytes_sent;
                    ssize_t n = write(fd, slots[i].request_buf + slots[i].bytes_sent, remaining);
                    if (n < 0) {
                        if (errno != EAGAIN && errno != EWOULDBLOCK) {
                            close(fd);
                            slots[i].state = STATE_UNUSED;
                            targ->failure_count++;
                            targ->conn_error_count++;
                            char strerror_buf[256];
                            const char *err_str = get_friendly_error(errno, strerror_buf, sizeof(strerror_buf));
                            log_failure(slots[i].key_index, 0, "Write Error", err_str);
                            active_conns--;
                        }
                    } else {
                        slots[i].bytes_sent += (size_t)n;
                        if (slots[i].bytes_sent == slots[i].request_len) {
                            slots[i].state = STATE_READING;
                        }
                    }
                }
            }
            
            if (slots[i].state == STATE_READING) {
                if (revents & POLLIN) {
                    if (slots[i].bytes_received >= sizeof(slots[i].response_buf) - 1) {
                        close(fd);
                        slots[i].state = STATE_UNUSED;
                        targ->failure_count++;
                        targ->conn_error_count++;
                        slots[i].response_buf[sizeof(slots[i].response_buf) - 1] = '\0';
                        log_failure(slots[i].key_index, 0, "Response Too Large or Invalid Buffer State", slots[i].response_buf);
                        active_conns--;
                        continue;
                    }
                    size_t remaining = sizeof(slots[i].response_buf) - slots[i].bytes_received - 1;
                    ssize_t n = read(fd, slots[i].response_buf + slots[i].bytes_received, remaining);
                    if (n < 0) {
                        if (errno != EAGAIN && errno != EWOULDBLOCK) {
                            close(fd);
                            slots[i].state = STATE_UNUSED;
                            targ->failure_count++;
                            targ->conn_error_count++;
                            char strerror_buf[256];
                            const char *err_str = get_friendly_error(errno, strerror_buf, sizeof(strerror_buf));
                            log_failure(slots[i].key_index, 0, "Read Error", err_str);
                            active_conns--;
                        }
                    } else if (n == 0) {
                        // EOF reached
                        slots[i].response_buf[slots[i].bytes_received] = '\0';
                        
                        int status_code = 0;
                        char *status_line = strstr(slots[i].response_buf, "HTTP/");
                        if (status_line) {
                            char *space = strchr(status_line, ' ');
                            if (space) {
                                char *endptr;
                                long val = strtol(space + 1, &endptr, 10);
                                if (endptr != space + 1) {
                                    status_code = (int)val;
                                }
                            }
                        }
                        
                        if (status_code == 200) {
                            targ->success_count++;
                        } else {
                            targ->failure_count++;
                            targ->http_error_count++;
                            char reason[64];
                            snprintf(reason, sizeof(reason), "HTTP Non-200 Status Code (%d)", status_code);
                            log_failure(slots[i].key_index, status_code, reason, slots[i].response_buf);
                        }
                        close(fd);
                        slots[i].state = STATE_UNUSED;
                        active_conns--;
                    } else {
                        slots[i].bytes_received += (size_t)n;
                    }
                }
            }
        }
    }
    
    for (int i = 0; i < max_concurrency; i++) {
        if (slots[i].state != STATE_UNUSED) {
            close(slots[i].fd);
        }
    }
    free(slots);
    free(pfds);
    targ->finished = true;
    pthread_exit(NULL);
    return NULL;
}

int main(int argc, char **argv) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_sigint;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    
    if (sigaction(SIGINT, &sa, NULL) != 0 || sigaction(SIGTERM, &sa, NULL) != 0) {
        fprintf(stderr, "Error: Failed to register signal handlers.\n");
        exit(EXIT_FAILURE);
    }
    signal(SIGPIPE, SIG_IGN);

    const char *host = DEFAULT_HOST;
    int port = DEFAULT_PORT;
    int total_requests = DEFAULT_NUM_REQS;
    int concurrency = DEFAULT_CONCURRENCY;
    int num_threads = DEFAULT_THREADS;
    const char *api_key = NULL;
    
    int opt;
    while ((opt = getopt(argc, argv, "h:p:n:c:t:k:")) != -1) {
        switch (opt) {
            case 'h': host = optarg; break;
            case 'p': {
                long val = strtol(optarg, NULL, 10);
                if (val <= 0 || val > 65535) {
                    fprintf(stderr, "Error: Port must be between 1 and 65535.\n");
                    exit(EXIT_FAILURE);
                }
                port = (int)val;
                break;
            }
            case 'n': {
                long val = strtol(optarg, NULL, 10);
                if (val < 0 || val > 100000000) {
                    fprintf(stderr, "Error: Total requests must be between 0 and 100,000,000.\n");
                    exit(EXIT_FAILURE);
                }
                total_requests = (int)val;
                break;
            }
            case 'c': {
                long val = strtol(optarg, NULL, 10);
                if (val <= 0 || val > 100000) {
                    fprintf(stderr, "Error: Concurrency must be between 1 and 100,000.\n");
                    exit(EXIT_FAILURE);
                }
                concurrency = (int)val;
                break;
            }
            case 't': {
                long val = strtol(optarg, NULL, 10);
                if (val <= 0 || val > 1024) {
                    fprintf(stderr, "Error: Threads must be between 1 and 1024.\n");
                    exit(EXIT_FAILURE);
                }
                num_threads = (int)val;
                break;
            }
            case 'k': api_key = optarg; break;
            default:
                fprintf(stderr, "Usage: %s [-h host] [-p port] [-n total_requests] [-c concurrency] [-t threads] [-k api_key]\n", argv[0]);
                exit(EXIT_FAILURE);
        }
    }

    if (num_threads <= 0 || num_threads > 1024) {
        fprintf(stderr, "Error: Number of threads must be between 1 and 1024.\n");
        exit(EXIT_FAILURE);
    }
    if (total_requests < 0) {
        fprintf(stderr, "Error: Total requests must be non-negative.\n");
        exit(EXIT_FAILURE);
    }
    if (concurrency <= 0) {
        fprintf(stderr, "Error: Concurrency must be greater than 0.\n");
        exit(EXIT_FAILURE);
    }
    
    printf("Starting bulk ingestion:\n");
    printf("  Host:         %s\n", host);
    printf("  Port:         %d\n", port);
    printf("  Total Req:    %d\n", total_requests);
    printf("  Concurrency:  %d (total across threads)\n", concurrency);
    printf("  Threads:      %d\n", num_threads);
    if (api_key) {
        printf("  Auth Key:     [PROVIDED]\n");
    }
    
    pthread_t *threads = malloc(num_threads * sizeof(pthread_t));
    ThreadArg *args = malloc(num_threads * sizeof(ThreadArg));
    if (!threads || !args) {
        fprintf(stderr, "Fatal: Out of memory during thread startup initialization.\n");
        free(threads);
        free(args);
        exit(EXIT_FAILURE);
    }
    
    if (num_threads > concurrency) {
        num_threads = concurrency; // idle threads would only steal request ranges
    }
    int reqs_per_thread = total_requests / num_threads;
    int req_remainder = total_requests % num_threads;
    int concurrency_per_thread = concurrency / num_threads;
    int conc_remainder = concurrency % num_threads;

    struct timespec start_time, end_time;
    clock_gettime(CLOCK_MONOTONIC, &start_time);

    int threads_created = 0;
    for (int i = 0; i < num_threads; i++) {
        // Distribute the remainder one request/connection per thread so no
        // single thread is left doing all the work.
        int req_count = reqs_per_thread + (i < req_remainder ? 1 : 0);
        args[i].host = host;
        args[i].port = port;
        args[i].total_requests = req_count;
        args[i].concurrency = concurrency_per_thread + (i < conc_remainder ? 1 : 0);
        args[i].api_key = api_key;
        args[i].thread_id = i;
        args[i].start_index = i * reqs_per_thread + (i < req_remainder ? i : req_remainder);
        args[i].end_index = args[i].start_index + req_count;
        args[i].success_count = 0;
        args[i].failure_count = 0;
        args[i].timeout_count = 0;
        args[i].conn_error_count = 0;
        args[i].http_error_count = 0;
        args[i].finished = false;
        
        int rc = pthread_create(&threads[i], NULL, loader_thread_fn, &args[i]);
        if (rc != 0) {
            fprintf(stderr, "Error: Failed to create thread %d (code: %d)\n", i, rc);
            break;
        }
        threads_created++;
    }
    
    if (threads_created == 0) {
        fprintf(stderr, "Fatal: No threads could be started.\n");
        free(threads);
        free(args);
        exit(EXIT_FAILURE);
    }
    
    // Progress monitoring loop
    while (1) {
        int done_threads = 0;
        int current_success = 0;
        int current_failure = 0;
        int current_timeouts = 0;
        int current_conn_errs = 0;
        int current_http_errs = 0;
        for (int i = 0; i < threads_created; i++) {
            current_success += args[i].success_count;
            current_failure += args[i].failure_count;
            current_timeouts += args[i].timeout_count;
            current_conn_errs += args[i].conn_error_count;
            current_http_errs += args[i].http_error_count;
            if (args[i].finished) {
                done_threads++;
            }
        }
        int total_done = current_success + current_failure;
        double pct = total_requests > 0 ? ((double)total_done / total_requests * 100.0) : 100.0;
        printf("\rProgress: %d/%d (%.1f%%) | Success: %d | Failures: %d (TO: %d, ConnErr: %d, HTTPErr: %d)", 
               total_done, total_requests, pct, current_success, current_failure,
               current_timeouts, current_conn_errs, current_http_errs);
        fflush(stdout);
        
        if (done_threads == threads_created) {
            break;
        }
        struct timespec req = { .tv_sec = 0, .tv_nsec = 100000000 };
        nanosleep(&req, NULL);
    }
    printf("\n");
    
    int total_success = 0;
    int total_failure = 0;
    int total_timeouts = 0;
    int total_conn_errs = 0;
    int total_http_errs = 0;
    for (int i = 0; i < threads_created; i++) {
        pthread_join(threads[i], NULL);
        total_success += args[i].success_count;
        total_failure += args[i].failure_count;
        total_timeouts += args[i].timeout_count;
        total_conn_errs += args[i].conn_error_count;
        total_http_errs += args[i].http_error_count;
    }
    
    clock_gettime(CLOCK_MONOTONIC, &end_time);
    double elapsed_sec = (end_time.tv_sec - start_time.tv_sec) + 
                          (end_time.tv_nsec - start_time.tv_nsec) / 1e9;
                          
    printf("\nIngestion Complete:\n");
    printf("  Elapsed Time: %.2f seconds\n", elapsed_sec);
    printf("  Successful:   %d\n", total_success);
    printf("  Failed:       %d (Timeouts: %d, Conn Errors: %d, HTTP Errors: %d)\n", 
           total_failure, total_timeouts, total_conn_errs, total_http_errs);
    if (elapsed_sec > 0.0) {
        printf("  Throughput:   %.2f req/sec\n", (total_success + total_failure) / elapsed_sec);
    }
    
    flush_log_buffer();
    
    free(threads);
    free(args);
    return 0;
}

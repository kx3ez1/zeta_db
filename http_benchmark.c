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
#include <netdb.h>
#include <poll.h>
#include <time.h>
#include <pthread.h>
#include <stdbool.h>
#include <signal.h>
#include <limits.h>
#include <getopt.h>

static volatile bool keep_running = true;

static void handle_sigint(int sig) {
    (void)sig;
    keep_running = false;
}

#define DEFAULT_CONCURRENCY 125
#define DEFAULT_TIMEOUT_SECS 2.0
#define DEFAULT_DURATION_SECS 10.0
#define DEFAULT_THREADS 4

typedef struct {
    char host[256];
    int port;
    char path[1024];
    char method[16];
    char *body;
    size_t body_len;
    const char *host_line;      // Pre-built "Host: ..." header line (with CRLF)
    const char *extra_headers;  // Pre-joined custom headers, each ending with CRLF
    
    int concurrency;
    int total_requests;
    double duration;
    double timeout;
    bool print_latencies;
    int thread_id;
    
    // Stats output
    int req_1xx;
    int req_2xx;
    int req_3xx;
    int req_4xx;
    int req_5xx;
    int req_others;
    int failure_count;
    int timeout_count;
    long long bytes_sent;
    long long bytes_received;
    
    // Latencies
    double *latencies;
    size_t latency_count;
    size_t latency_capacity;
    
    volatile bool finished;
} ThreadArg;

typedef enum {
    STATE_UNUSED = 0,
    STATE_CONNECTING,
    STATE_WRITING,
    STATE_READING,
} ConnState;

#define REQ_BUF_SIZE 4096
#define RESP_BUF_SIZE 8192

typedef struct {
    int fd;
    ConnState state;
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
static void format_bytes(double bytes, char *buf, size_t buf_len) {
    if (bytes >= 1024.0 * 1024.0 * 1024.0) {
        snprintf(buf, buf_len, "%.2f GB", bytes / (1024.0 * 1024.0 * 1024.0));
    } else if (bytes >= 1024.0 * 1024.0) {
        snprintf(buf, buf_len, "%.2f MB", bytes / (1024.0 * 1024.0));
    } else if (bytes >= 1024.0) {
        snprintf(buf, buf_len, "%.2f KB", bytes / 1024.0);
    } else {
        snprintf(buf, buf_len, "%.2f B", bytes);
    }
}

static double parse_duration(const char *str) {
    char *endptr;
    double val = strtod(str, &endptr);
    if (endptr == str) return -1.0;
    if (*endptr == '\0') return val;
    if (strcmp(endptr, "ms") == 0) return val / 1000.0;
    if (strcmp(endptr, "s") == 0) return val;
    if (strcmp(endptr, "m") == 0) return val * 60.0;
    if (strcmp(endptr, "h") == 0) return val * 3600.0;
    return -1.0;
}

static int parse_url(const char *url, char *host, int *port, char *path) {
    if (strncmp(url, "http://", 7) != 0) {
        return -1;
    }
    const char *p = url + 7;
    const char *colon = strchr(p, ':');
    const char *slash = strchr(p, '/');
    
    if (slash == NULL) {
        strcpy(path, "/");
    } else {
        if (strlen(slash) >= 1024) return -1;
        strcpy(path, slash);
    }
    
    if (colon && (!slash || colon < slash)) {
        int host_len = colon - p;
        if (host_len >= 256) return -1;
        strncpy(host, p, host_len);
        host[host_len] = '\0';
        
        char port_str[16];
        int port_len = (slash ? slash : p + strlen(p)) - (colon + 1);
        if (port_len >= 16) return -1;
        strncpy(port_str, colon + 1, port_len);
        port_str[port_len] = '\0';
        *port = atoi(port_str);
    } else {
        int host_len = (slash ? slash : p + strlen(p)) - p;
        if (host_len >= 256) return -1;
        strncpy(host, p, host_len);
        host[host_len] = '\0';
        *port = 80;
    }
    return 0;
}

// Compare double for qsort
static int compare_doubles(const void *a, const void *b) {
    double da = *(const double *)a;
    double db = *(const double *)b;
    return (da > db) - (da < db);
}

// Thread function
static void* benchmark_thread_fn(void *arg) {
    ThreadArg *targ = (ThreadArg*)arg;
    int max_concurrency = targ->concurrency;
    
    // Resolve DNS once per thread or reuse resolved address
    struct addrinfo hints, *res;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%d", targ->port);
    
    if (getaddrinfo(targ->host, port_str, &hints, &res) != 0) {
        fprintf(stderr, "[Thread %d] Failed to resolve host: %s\n", targ->thread_id, targ->host);
        targ->finished = true;
        pthread_exit(NULL);
        return NULL;
    }

    ConnSlot *slots = calloc((size_t)max_concurrency, sizeof(ConnSlot));
    struct pollfd *pfds = calloc((size_t)max_concurrency, sizeof(struct pollfd));
    if (!slots || !pfds) {
        fprintf(stderr, "[Thread %d] Out of memory allocating slots\n", targ->thread_id);
        freeaddrinfo(res);
        free(slots);
        free(pfds);
        targ->finished = true;
        pthread_exit(NULL);
        return NULL;
    }
    
    int active_conns = 0;
    int requests_sent = 0;
    int requests_completed = 0;
    
    struct timespec thread_start;
    clock_gettime(CLOCK_MONOTONIC, &thread_start);
    
    while (keep_running) {
        // Check duration limit or request count limit
        struct timespec now;
        clock_gettime(CLOCK_MONOTONIC, &now);
        double elapsed_total = (now.tv_sec - thread_start.tv_sec) + 
                               (now.tv_nsec - thread_start.tv_nsec) / 1e9;
        
        bool over_limit = false;
        if (targ->duration > 0 && elapsed_total >= targ->duration) {
            over_limit = true;
        }
        if (targ->total_requests > 0 && requests_completed >= targ->total_requests) {
            over_limit = true;
        }
        
        if (over_limit && active_conns == 0) {
            break;
        }
        
        // Fill up empty slots with new connections if not over limit
        for (int i = 0; i < max_concurrency && !over_limit; i++) {
            // Additional check for total request limit before starting new connection
            if (targ->total_requests > 0 && requests_sent >= targ->total_requests) {
                break;
            }
            
            if (slots[i].state == STATE_UNUSED) {
                int fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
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
                slots[i].bytes_sent = 0;
                slots[i].bytes_received = 0;
                clock_gettime(CLOCK_MONOTONIC, &slots[i].start_time);
                
                // Construct HTTP Request
                int req_len_written;
                if (targ->body && targ->body_len > 0) {
                    req_len_written = snprintf(slots[i].request_buf, sizeof(slots[i].request_buf),
                        "%s %s HTTP/1.1\r\n"
                        "%s"
                        "%s"
                        "User-Agent: http-benchmark/1.0\r\n"
                        "Accept: */*\r\n"
                        "Content-Type: application/json\r\n"
                        "Content-Length: %zu\r\n"
                        "Connection: close\r\n\r\n"
                        "%s",
                        targ->method, targ->path, targ->host_line, targ->extra_headers,
                        targ->body_len, targ->body);
                } else {
                    req_len_written = snprintf(slots[i].request_buf, sizeof(slots[i].request_buf),
                        "%s %s HTTP/1.1\r\n"
                        "%s"
                        "%s"
                        "User-Agent: http-benchmark/1.0\r\n"
                        "Accept: */*\r\n"
                        "Connection: close\r\n\r\n",
                        targ->method, targ->path, targ->host_line, targ->extra_headers);
                }
                
                if (req_len_written < 0 || (size_t)req_len_written >= sizeof(slots[i].request_buf)) {
                    close(fd);
                    slots[i].state = STATE_UNUSED;
                    targ->failure_count++;
                    requests_sent++;
                    requests_completed++;
                    continue;
                }
                slots[i].request_len = (size_t)req_len_written;
                
                int ret = connect(fd, res->ai_addr, res->ai_addrlen);
                if (ret < 0) {
                    if (errno != EINPROGRESS) {
                        close(fd);
                        slots[i].state = STATE_UNUSED;
                        targ->failure_count++;
                        requests_sent++;
                        requests_completed++;
                        continue;
                    }
                } else {
                    slots[i].state = STATE_WRITING;
                }
                
                active_conns++;
                requests_sent++;
            }
        }
        
        if (active_conns == 0) {
            break;
        }
        
        // Build pollfd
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
        
        int poll_ret = poll(pfds, (nfds_t)max_concurrency, 50);
        if (poll_ret < 0) {
            if (errno == EINTR) continue;
            break;
        }
        
        // Process active slots
        for (int i = 0; i < max_concurrency; i++) {
            if (slots[i].state == STATE_UNUSED) continue;
            
            // Check socket timeout
            struct timespec now;
            clock_gettime(CLOCK_MONOTONIC, &now);
            double elapsed = (now.tv_sec - slots[i].start_time.tv_sec) + 
                             (now.tv_nsec - slots[i].start_time.tv_nsec) / 1e9;
            if (elapsed > targ->timeout) {
                close(slots[i].fd);
                slots[i].state = STATE_UNUSED;
                targ->failure_count++;
                targ->timeout_count++;
                active_conns--;
                requests_completed++;
                continue;
            }
            
            int fd = slots[i].fd;
            short revents = pfds[i].revents;
            
            if (revents & (POLLERR | POLLHUP | POLLNVAL)) {
                if (slots[i].state == STATE_READING && (revents & POLLIN)) {
                    // Defer error handling to read() to read any remaining buffer
                } else {
                    close(fd);
                    slots[i].state = STATE_UNUSED;
                    targ->failure_count++;
                    active_conns--;
                    requests_completed++;
                    continue;
                }
            }
            
            if (slots[i].state == STATE_CONNECTING) {
                if (revents & POLLOUT) {
                    int err = 0;
                    socklen_t len = sizeof(err);
                    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) < 0 || err != 0) {
                        close(fd);
                        slots[i].state = STATE_UNUSED;
                        targ->failure_count++;
                        active_conns--;
                        requests_completed++;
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
                            active_conns--;
                            requests_completed++;
                        }
                    } else {
                        slots[i].bytes_sent += (size_t)n;
                        targ->bytes_sent += n;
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
                        active_conns--;
                        requests_completed++;
                        continue;
                    }
                    size_t remaining = sizeof(slots[i].response_buf) - slots[i].bytes_received - 1;
                    ssize_t n = read(fd, slots[i].response_buf + slots[i].bytes_received, remaining);
                    if (n < 0) {
                        if (errno != EAGAIN && errno != EWOULDBLOCK) {
                            close(fd);
                            slots[i].state = STATE_UNUSED;
                            targ->failure_count++;
                            active_conns--;
                            requests_completed++;
                        }
                    } else if (n == 0) {
                        // EOF reached, response complete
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
                        
                        if (status_code >= 100 && status_code < 200) targ->req_1xx++;
                        else if (status_code >= 200 && status_code < 300) targ->req_2xx++;
                        else if (status_code >= 300 && status_code < 400) targ->req_3xx++;
                        else if (status_code >= 400 && status_code < 500) targ->req_4xx++;
                        else if (status_code >= 500 && status_code < 600) targ->req_5xx++;
                        else targ->req_others++;
                        
                        // Track latency if requested and HTTP status is code parsed successfully
                        if (targ->print_latencies && status_code > 0) {
                            struct timespec now_lat;
                            clock_gettime(CLOCK_MONOTONIC, &now_lat);
                            double latency = (now_lat.tv_sec - slots[i].start_time.tv_sec) +
                                             (now_lat.tv_nsec - slots[i].start_time.tv_nsec) / 1e9;
                            
                            if (targ->latency_count >= targ->latency_capacity) {
                                size_t new_cap = targ->latency_capacity == 0 ? 1024 : targ->latency_capacity * 2;
                                double *new_arr = realloc(targ->latencies, new_cap * sizeof(double));
                                if (new_arr) {
                                    targ->latencies = new_arr;
                                    targ->latency_capacity = new_cap;
                                }
                            }
                            if (targ->latency_count < targ->latency_capacity) {
                                targ->latencies[targ->latency_count++] = latency;
                            }
                        }
                        
                        close(fd);
                        slots[i].state = STATE_UNUSED;
                        active_conns--;
                        requests_completed++;
                    } else {
                        slots[i].bytes_received += (size_t)n;
                        targ->bytes_received += n;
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
    
    freeaddrinfo(res);
    free(slots);
    free(pfds);
    targ->finished = true;
    pthread_exit(NULL);
    return NULL;
}

static void print_help(const char *progname) {
    printf("Usage: %s [options] <URL>\n\n", progname);
    printf("Options:\n");
    printf("  -c, --connections=NUM     Maximum number of concurrent connections (default: 125)\n");
    printf("  -t, --timeout=DURATION    Socket/request timeout (default: 2s)\n");
    printf("  -l, --latencies           Print latency statistics (default: off)\n");
    printf("  -m, --method=METHOD       Request method (default: GET)\n");
    printf("  -b, --body=STRING         Request body\n");
    printf("  -f, --body-file=FILE      File to use as request body\n");
    printf("  -n, --requests=NUM        Number of requests to perform\n");
    printf("  -d, --duration=DURATION   Duration of test (default: 10s if no request count is specified)\n");
    printf("  -T, --threads=NUM         Number of OS threads to use (default: 4)\n");
    printf("  -H, --header=HEADER       Custom header to send, e.g. -H \"Authorization: Basic xxx\"\n");
    printf("                            (repeatable; a Host: header overrides the default)\n");
    printf("  -h, --help                Display this help message\n\n");
    printf("Durations can be specified with a suffix: 'ms', 's', 'm', 'h' (e.g., 2s, 500ms).\n");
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

    int concurrency = DEFAULT_CONCURRENCY;
    double timeout = DEFAULT_TIMEOUT_SECS;
    bool print_latencies = false;
    const char *method = "GET";
    const char *body_str = NULL;
    const char *body_file = NULL;
    int total_requests = -1;
    double duration = -1.0;
    int num_threads = DEFAULT_THREADS;

    char **custom_headers = NULL;
    int custom_header_count = 0;

    static struct option long_options[] = {
        {"connections", required_argument, 0, 'c'},
        {"timeout", required_argument, 0, 't'},
        {"latencies", no_argument, 0, 'l'},
        {"method", required_argument, 0, 'm'},
        {"body", required_argument, 0, 'b'},
        {"body-file", required_argument, 0, 'f'},
        {"requests", required_argument, 0, 'n'},
        {"duration", required_argument, 0, 'd'},
        {"threads", required_argument, 0, 'T'},
        {"header", required_argument, 0, 'H'},
        {"help", no_argument, 0, 'h'},
        {0, 0, 0, 0}
    };

    int opt;
    while ((opt = getopt_long(argc, argv, "c:t:lm:b:f:n:d:T:H:h", long_options, NULL)) != -1) {
        switch (opt) {
            case 'c':
                concurrency = atoi(optarg);
                break;
            case 't':
                timeout = parse_duration(optarg);
                break;
            case 'l':
                print_latencies = true;
                break;
            case 'm':
                method = optarg;
                break;
            case 'b':
                body_str = optarg;
                break;
            case 'f':
                body_file = optarg;
                break;
            case 'n':
                total_requests = atoi(optarg);
                break;
            case 'd':
                duration = parse_duration(optarg);
                break;
            case 'T':
                num_threads = atoi(optarg);
                break;
            case 'H': {
                if (!strchr(optarg, ':')) {
                    fprintf(stderr, "Error: Invalid header '%s' (expected 'Name: Value').\n", optarg);
                    exit(EXIT_FAILURE);
                }
                char **tmp = realloc(custom_headers, ((size_t)custom_header_count + 1) * sizeof(char*));
                if (!tmp) {
                    fprintf(stderr, "Error: Out of memory storing headers.\n");
                    exit(EXIT_FAILURE);
                }
                custom_headers = tmp;
                custom_headers[custom_header_count++] = optarg;
                break;
            }
            case 'h':
                print_help(argv[0]);
                exit(EXIT_SUCCESS);
            default:
                fprintf(stderr, "Usage: %s [options] <URL>\n", argv[0]);
                exit(EXIT_FAILURE);
        }
    }
    
    if (optind >= argc) {
        fprintf(stderr, "Error: Missing target URL.\n");
        exit(EXIT_FAILURE);
    }
    const char *url = argv[optind];
    
    char host[256];
    int port;
    char path[1024];
    if (parse_url(url, host, &port, path) != 0) {
        fprintf(stderr, "Error: Invalid URL. Only 'http://' URLs are supported.\n");
        exit(EXIT_FAILURE);
    }
    
    if (strlen(method) >= 16) {
        fprintf(stderr, "Error: Method name is too long (max 15 characters).\n");
        exit(EXIT_FAILURE);
    }

    // Pre-build the Host header line and extra custom headers
    char *host_line = malloc(512);
    char *extra_headers = malloc(4096);
    if (!host_line || !extra_headers) {
        fprintf(stderr, "Error: Out of memory building headers.\n");
        exit(EXIT_FAILURE);
    }
    snprintf(host_line, 512, "Host: %s:%d\r\n", host, port);
    extra_headers[0] = '\0';
    for (int i = 0; i < custom_header_count; i++) {
        const char *h = custom_headers[i];
        if (strncasecmp(h, "Host:", 5) == 0) {
            // Custom Host header overrides the default one
            if (h[strlen(h) - 1] == '\n') {
                snprintf(host_line, 512, "%s", h);
            } else {
                snprintf(host_line, 512, "%s\r\n", h);
            }
        } else {
            size_t used = strlen(extra_headers);
            if (used + strlen(h) + 3 >= 4096) {
                fprintf(stderr, "Error: Too many/long custom headers.\n");
                exit(EXIT_FAILURE);
            }
            if (h[strlen(h) - 1] == '\n') {
                snprintf(extra_headers + used, 4096 - used, "%s", h);
            } else {
                snprintf(extra_headers + used, 4096 - used, "%s\r\n", h);
            }
        }
    }
    
    // Read body from file if specified
    char *final_body = NULL;
    size_t final_body_len = 0;
    if (body_file) {
        FILE *f = fopen(body_file, "rb");
        if (!f) {
            fprintf(stderr, "Error: Failed to open body file '%s': %s\n", body_file, strerror(errno));
            exit(EXIT_FAILURE);
        }
        fseek(f, 0, SEEK_END);
        long sz = ftell(f);
        fseek(f, 0, SEEK_SET);
        if (sz > 0) {
            final_body = malloc((size_t)sz + 1);
            if (final_body) {
                size_t read_bytes = fread(final_body, 1, (size_t)sz, f);
                final_body[read_bytes] = '\0';
                final_body_len = read_bytes;
            }
        }
        fclose(f);
    } else if (body_str) {
        final_body = strdup(body_str);
        final_body_len = strlen(final_body);
    }
    
    // If neither requests nor duration is specified, default to 10s duration
    if (total_requests <= 0 && duration <= 0) {
        duration = DEFAULT_DURATION_SECS;
    }
    
    if (concurrency < 1) concurrency = 1;
    if (num_threads < 1) num_threads = 1;
    if (num_threads > concurrency) num_threads = concurrency;
    
    int concurrency_per_thread = concurrency / num_threads;
    int requests_per_thread = (total_requests > 0) ? (total_requests / num_threads) : -1;
    
    printf("Benchmarking %s (port %d, path %s):\n", host, port, path);
    printf("  %d threads, %d connections per thread\n", num_threads, concurrency_per_thread);
    if (total_requests > 0) {
        printf("  Limit: %d total requests\n", total_requests);
    } else {
        printf("  Limit: %.1fs duration\n", duration);
    }
    printf("\n");
    
    pthread_t *threads = malloc((size_t)num_threads * sizeof(pthread_t));
    ThreadArg *args = malloc((size_t)num_threads * sizeof(ThreadArg));
    if (!threads || !args) {
        fprintf(stderr, "Error: Out of memory allocating thread structures.\n");
        free(threads);
        free(args);
        free(final_body);
        exit(EXIT_FAILURE);
    }
    
    struct timespec start_time, end_time;
    clock_gettime(CLOCK_MONOTONIC, &start_time);
    
    int threads_created = 0;
    for (int i = 0; i < num_threads; i++) {
        strcpy(args[i].host, host);
        args[i].port = port;
        strcpy(args[i].path, path);
        strcpy(args[i].method, method);
        args[i].body = final_body;
        args[i].body_len = final_body_len;
        args[i].host_line = host_line;
        args[i].extra_headers = extra_headers;
        args[i].concurrency = concurrency_per_thread;
        // Last thread takes remainder of requests
        args[i].total_requests = (i == num_threads - 1 && total_requests > 0) 
            ? (total_requests - (num_threads - 1) * requests_per_thread) 
            : requests_per_thread;
        args[i].duration = duration;
        args[i].timeout = timeout;
        args[i].print_latencies = print_latencies;
        args[i].thread_id = i;
        
        args[i].req_1xx = 0;
        args[i].req_2xx = 0;
        args[i].req_3xx = 0;
        args[i].req_4xx = 0;
        args[i].req_5xx = 0;
        args[i].req_others = 0;
        args[i].failure_count = 0;
        args[i].timeout_count = 0;
        args[i].bytes_sent = 0;
        args[i].bytes_received = 0;
        
        args[i].latencies = NULL;
        args[i].latency_count = 0;
        args[i].latency_capacity = 0;
        args[i].finished = false;
        
        int rc = pthread_create(&threads[i], NULL, benchmark_thread_fn, &args[i]);
        if (rc != 0) {
            fprintf(stderr, "Error: Failed to create thread %d: %s\n", i, strerror(rc));
            keep_running = false;
            for (int j = 0; j < i; j++) {
                pthread_join(threads[j], NULL);
                free(args[j].latencies);
            }
            free(threads);
            free(args);
            free(final_body);
            exit(EXIT_FAILURE);
        }
        threads_created++;
    }
    
    // Progress monitoring loop
    while (1) {
        int done_threads = 0;
        int current_1xx = 0, current_2xx = 0, current_3xx = 0, current_4xx = 0, current_5xx = 0, current_others = 0;
        int current_failures = 0, current_timeouts = 0;
        for (int i = 0; i < threads_created; i++) {
            current_1xx += args[i].req_1xx;
            current_2xx += args[i].req_2xx;
            current_3xx += args[i].req_3xx;
            current_4xx += args[i].req_4xx;
            current_5xx += args[i].req_5xx;
            current_others += args[i].req_others;
            current_failures += args[i].failure_count;
            current_timeouts += args[i].timeout_count;
            if (args[i].finished) {
                done_threads++;
            }
        }
        int total_done = current_1xx + current_2xx + current_3xx + current_4xx + current_5xx + current_others;
        
        struct timespec now_check;
        clock_gettime(CLOCK_MONOTONIC, &now_check);
        double elapsed_check = (now_check.tv_sec - start_time.tv_sec) + 
                               (now_check.tv_nsec - start_time.tv_nsec) / 1e9;
        
        if (total_requests > 0) {
            double pct = ((double)total_done / total_requests) * 100.0;
            printf("\rProgress: %d/%d (%.1f%%) | Success: %d | Failures: %d | Timeouts: %d | %.1fs elapsed", 
                   total_done, total_requests, pct, current_2xx, current_failures, current_timeouts, elapsed_check);
        } else {
            double pct = (elapsed_check / duration) * 100.0;
            if (pct > 100.0) pct = 100.0;
            printf("\rProgress: %.1fs/%.1fs (%.1f%%) | Req count: %d | Success: %d | Failures: %d", 
                   elapsed_check, duration, pct, total_done, current_2xx, current_failures);
        }
        fflush(stdout);
        
        if (done_threads == threads_created) {
            break;
        }
        struct timespec req_sleep = { .tv_sec = 0, .tv_nsec = 100000000 };
        nanosleep(&req_sleep, NULL);
    }
    printf("\n");
    
    // Wait for all threads
    for (int i = 0; i < threads_created; i++) {
        pthread_join(threads[i], NULL);
    }
    
    clock_gettime(CLOCK_MONOTONIC, &end_time);
    double elapsed_sec = (end_time.tv_sec - start_time.tv_sec) + 
                          (end_time.tv_nsec - start_time.tv_nsec) / 1e9;
    
    // Combine stats
    int total_1xx = 0, total_2xx = 0, total_3xx = 0, total_4xx = 0, total_5xx = 0, total_others = 0;
    int total_failures = 0, total_timeouts = 0;
    long long total_bytes_sent = 0;
    long long total_bytes_received = 0;
    size_t total_latency_count = 0;
    for (int i = 0; i < threads_created; i++) {
        total_1xx += args[i].req_1xx;
        total_2xx += args[i].req_2xx;
        total_3xx += args[i].req_3xx;
        total_4xx += args[i].req_4xx;
        total_5xx += args[i].req_5xx;
        total_others += args[i].req_others;
        total_failures += args[i].failure_count;
        total_timeouts += args[i].timeout_count;
        total_bytes_sent += args[i].bytes_sent;
        total_bytes_received += args[i].bytes_received;
        total_latency_count += args[i].latency_count;
    }
    
    int total_requests_done = total_1xx + total_2xx + total_3xx + total_4xx + total_5xx + total_others;
    
    printf("\n\033[1;32mFinished benchmarking in %.2fs\033[0m\n", elapsed_sec);
    printf("Requests: \033[1;34m%d\033[0m total, \033[1;31m%d\033[0m failed, \033[1;33m%d\033[0m timed out\n", 
           total_requests_done, total_failures, total_timeouts);
    
    char sent_str[32], recv_str[32], total_str[32];
    format_bytes((double)total_bytes_sent, sent_str, sizeof(sent_str));
    format_bytes((double)total_bytes_received, recv_str, sizeof(recv_str));
    format_bytes((double)(total_bytes_sent + total_bytes_received), total_str, sizeof(total_str));
    printf("Data transferred: \033[1;36m%s\033[0m (Sent: %s, Received: %s)\n", total_str, sent_str, recv_str);
    
    printf("\nHTTP codes:\n");
    printf("    1xx - \033[1;30m%d\033[0m, 2xx - \033[1;32m%d\033[0m, 3xx - \033[1;33m%d\033[0m, 4xx - \033[1;31m%d\033[0m, 5xx - \033[1;31;40m%d\033[0m\n", 
           total_1xx, total_2xx, total_3xx, total_4xx, total_5xx);
    printf("    others - \033[1;35m%d\033[0m\n", total_others);
    if (elapsed_sec > 0) {
        char rate_str[32];
        double total_bytes = (double)(total_bytes_sent + total_bytes_received);
        format_bytes(total_bytes / elapsed_sec, rate_str, sizeof(rate_str));
        printf("Throughput: \033[1;35m%.2f req/sec\033[0m | \033[1;36m%s/sec\033[0m\n", total_requests_done / elapsed_sec, rate_str);
    }
    
    if (print_latencies && total_latency_count > 0) {
        // Collect all latencies
        double *all_latencies = malloc(total_latency_count * sizeof(double));
        if (all_latencies) {
            size_t idx = 0;
            double sum = 0;
            for (int i = 0; i < threads_created; i++) {
                if (args[i].latencies) {
                    for (size_t j = 0; j < args[i].latency_count; j++) {
                        all_latencies[idx++] = args[i].latencies[j];
                        sum += args[i].latencies[j];
                    }
                }
            }
            
            qsort(all_latencies, total_latency_count, sizeof(double), compare_doubles);
            
            double min_lat = all_latencies[0];
            double max_lat = all_latencies[total_latency_count - 1];
            double mean_lat = sum / total_latency_count;
            
            double p50 = all_latencies[(size_t)(total_latency_count * 0.50)];
            double p90 = all_latencies[(size_t)(total_latency_count * 0.90)];
            double p95 = all_latencies[(size_t)(total_latency_count * 0.95)];
            double p99 = all_latencies[(size_t)(total_latency_count * 0.99)];
            
            printf("\nLatency Statistics:\n");
            printf("  Min:    %.2fms\n", min_lat * 1000.0);
            printf("  Max:    %.2fms\n", max_lat * 1000.0);
            printf("  Mean:   %.2fms\n", mean_lat * 1000.0);
            printf("  p50:    %.2fms\n", p50 * 1000.0);
            printf("  p90:    %.2fms\n", p90 * 1000.0);
            printf("  p95:    %.2fms\n", p95 * 1000.0);
            printf("  p99:    %.2fms\n", p99 * 1000.0);
            
            free(all_latencies);
        }
    }
    
    // Clean up
    for (int i = 0; i < threads_created; i++) {
        free(args[i].latencies);
    }
    free(threads);
    free(args);
    free(final_body);
    free(host_line);
    free(extra_headers);

    return 0;
}

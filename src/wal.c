#include "wal.h"
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <fcntl.h>
#include <string.h>
#include <strings.h>
#include <pthread.h>
#include <sys/time.h>
#include <errno.h>

#define BUFFER_SIZE (1024 * 1024 * 8) // 8MB buffers

#define WAL_MAX_KEY_LEN (1024u * 1024u)         // 1MB
#define WAL_MAX_VALUE_LEN (16u * 1024u * 1024u) // 16MB

// v2 record layout (little-endian):
//   [k_len u32][v_len u32][type u32][crc32 u32][version u64][key bytes][value bytes]
// The CRC32 covers type + version + key + value (everything after the crc field).
// Files starting with the magic "ZDB1" are v2; anything else is treated as the
// legacy 12-byte header format ([k_len][v_len][type]).
#define WAL_V2_MAGIC 0x3142445AU /* "ZDB1" */
#define WAL_HEADER_SIZE 24u

typedef struct {
    char *data;
    size_t offset;
    size_t capacity;
} WalBuffer;

typedef struct {
    int fd;
    bool sync_always;
    volatile bool running;
    pthread_t thread;
    pthread_mutex_t mutex;
    pthread_mutex_t io_mutex; // serializes fd writes: flusher vs oversized records
    pthread_cond_t flush_cond; // signals the flusher that active_buf has data
    pthread_cond_t sync_cond;  // broadcast after each successful fdatasync
    WalBuffer buffer_a;
    WalBuffer buffer_b;
    WalBuffer *active_buf; // Points to buffer_a or buffer_b
    WalBuffer *flush_buf;  // Points to the other buffer
    uint64_t appended_bytes; // total logical bytes appended (mutex-protected)
    uint64_t flushed_bytes;  // bytes handed to the writer at swap time
    uint64_t synced_bytes;   // bytes known to be fsynced to disk
    bool write_failed;       // sticky: a flush failed, durability is broken
    uint64_t write_errors;
} WalContext;

static void (*yield_callback)(void) = NULL;

void wal_register_yield_callback(void (*cb)(void)) {
    yield_callback = cb;
}

static bool safe_write(int fd, const void *buf, size_t count) {
    const char *ptr = buf;
    size_t total_written = 0;
    while (total_written < count) {
        ssize_t n = write(fd, ptr + total_written, count - total_written);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (n == 0) return false;
        total_written += (size_t)n;
    }
    return true;
}

// CRC-32 (IEEE 802.3), table-driven. The table is built in wal_start_logger
// before the flush thread (or any appender) is created.
static uint32_t crc_table[256];

static void crc32_init_table(void) {
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = i;
        for (int k = 0; k < 8; k++) {
            c = (c & 1) ? (0xEDB88320U ^ (c >> 1)) : (c >> 1);
        }
        crc_table[i] = c;
    }
}

static uint32_t wal_crc32(const void *buf, size_t len, uint32_t seed) {
    const uint8_t *p = (const uint8_t*)buf;
    uint32_t c = seed ^ 0xFFFFFFFFU;
    for (size_t i = 0; i < len; i++) {
        c = crc_table[(c ^ p[i]) & 0xFF] ^ (c >> 8);
    }
    return c ^ 0xFFFFFFFFU;
}

static uint32_t wal_record_crc(uint32_t type, uint64_t version,
                               const char *key, uint32_t k_len,
                               const void *data, uint32_t v_len) {
    uint32_t crc = wal_crc32(&type, sizeof(type), 0);
    crc = wal_crc32(&version, sizeof(version), crc);
    crc = wal_crc32(key, k_len, crc);
    if (v_len > 0) {
        crc = wal_crc32(data, v_len, crc);
    }
    return crc;
}

static size_t wal_encode_record(char *dest, uint32_t k_len, uint32_t v_len, uint32_t type,
                                const char *key, const void *data, uint64_t version) {
    uint32_t crc = wal_record_crc(type, version, key, k_len, data, v_len);
    memcpy(dest, &k_len, 4);
    memcpy(dest + 4, &v_len, 4);
    memcpy(dest + 8, &type, 4);
    memcpy(dest + 12, &crc, 4);
    memcpy(dest + 16, &version, 8);
    memcpy(dest + 24, key, k_len);
    if (v_len > 0) {
        memcpy(dest + 24 + k_len, data, v_len);
    }
    return WAL_HEADER_SIZE + (size_t)k_len + v_len;
}

static void* wal_background_flush_loop(void *arg) {
    WalContext *ctx = (WalContext*)arg;
    struct timespec ts;
    struct timeval tv;

    while (__atomic_load_n(&ctx->running, __ATOMIC_RELAXED)) {
        gettimeofday(&tv, NULL);
        ts.tv_sec = tv.tv_sec + 1;
        ts.tv_nsec = tv.tv_usec * 1000;

        pthread_mutex_lock(&ctx->mutex);

        // Wait up to 1 second, or wake up instantly if explicitly signaled (e.g. buffer full)
        pthread_cond_timedwait(&ctx->flush_cond, &ctx->mutex, &ts);

        // Swap buffers if active_buf has data
        if (ctx->active_buf->offset > 0) {
            WalBuffer *temp = ctx->active_buf;
            ctx->active_buf = ctx->flush_buf;
            ctx->flush_buf = temp;
            ctx->flushed_bytes = ctx->appended_bytes;
        }

        pthread_mutex_unlock(&ctx->mutex);

        // Safe disk write because no worker thread touches flush_buf.
        // io_mutex keeps this write from interleaving with synchronous
        // oversized-record writes in wal_append.
        if (ctx->flush_buf->offset > 0) {
            pthread_mutex_lock(&ctx->io_mutex);
            bool ok = safe_write(ctx->fd, ctx->flush_buf->data, ctx->flush_buf->offset);
            if (ok) {
                fdatasync(ctx->fd); // Hardware sync
            }
            pthread_mutex_unlock(&ctx->io_mutex);
            pthread_mutex_lock(&ctx->mutex);
            if (ok) {
                ctx->synced_bytes = ctx->flushed_bytes;
                pthread_cond_broadcast(&ctx->sync_cond);
            } else {
                ctx->write_failed = true;
                ctx->write_errors++;
                if (ctx->write_errors == 1 || ctx->write_errors % 100 == 0) {
                    fprintf(stderr, "[WAL] ERROR: flush write failed (%llu total errors); "
                            "durability is degraded until restart\n",
                            (unsigned long long)ctx->write_errors);
                }
            }
            ctx->flush_buf->offset = 0;
            pthread_mutex_unlock(&ctx->mutex);
        }
    }
    return NULL;
}

// read() that retries on EINTR and loops on short reads; returns the number
// of bytes read (short only at EOF/error).
static ssize_t wal_read_full(int fd, void *buf, size_t count) {
    size_t done = 0;
    while (done < count) {
        ssize_t n = read(fd, (char*)buf + done, count - done);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) break;
        done += (size_t)n;
    }
    return (ssize_t)done;
}

void wal_recover(CoreEngine *db, const char *path) {
    // wal_recover runs before wal_start_logger, so the CRC table may not be
    // initialized yet. Building it is cheap and idempotent.
    crc32_init_table();

    int fd = open(path, O_RDWR);
    if (fd < 0) return;

    uint32_t magic = 0;
    bool v2 = (wal_read_full(fd, &magic, 4) == 4 && magic == WAL_V2_MAGIC);
    off_t valid_end = 0;

    if (v2) {
        valid_end = 4;
        uint32_t k_len, v_len, type, stored_crc;
        uint64_t version;
        while (wal_read_full(fd, &k_len, 4) == 4 &&
               wal_read_full(fd, &v_len, 4) == 4 &&
               wal_read_full(fd, &type, 4) == 4 &&
               wal_read_full(fd, &stored_crc, 4) == 4 &&
               wal_read_full(fd, &version, 8) == 8) {
            if (k_len == 0 && v_len == 0) break;
            if (k_len > WAL_MAX_KEY_LEN || v_len > WAL_MAX_VALUE_LEN || type > VAL_JSON_BLOB) break;

            char *key = malloc((size_t)k_len + 1);
            void *data = v_len > 0 ? malloc(v_len) : NULL;
            if (!key || (v_len > 0 && !data)) {
                free(key); free(data);
                break;
            }
            if (wal_read_full(fd, key, k_len) != (ssize_t)k_len ||
                (v_len > 0 && wal_read_full(fd, data, v_len) != (ssize_t)v_len)) {
                free(key); free(data);
                break;
            }
            key[k_len] = '\0';

            if (wal_record_crc(type, version, key, k_len, data, v_len) != stored_crc) {
                free(key); free(data);
                break;
            }

            if (v_len == 0) {
                engine_put_raw(db, key, (ValueType)type, NULL, 0); // tombstone
            } else {
                engine_put_raw_versioned(db, key, (ValueType)type, data, v_len, version);
            }
            free(key); free(data);
            valid_end += WAL_HEADER_SIZE + (off_t)k_len + v_len;
        }
    } else {
        // Legacy format: [k_len u32][v_len u32][type u32][key][value]
        if (lseek(fd, 0, SEEK_SET) != 0) {
            close(fd);
            return;
        }
        uint32_t k_len, v_len, type;
        while (wal_read_full(fd, &k_len, 4) == 4) {
            if (wal_read_full(fd, &v_len, 4) != 4) break;
            if (wal_read_full(fd, &type, 4) != 4) break;

            // Prevent infinite loops on corrupted/empty records
            if (k_len == 0 && v_len == 0) break;
            if (k_len > WAL_MAX_KEY_LEN || v_len > WAL_MAX_VALUE_LEN || type > VAL_JSON_BLOB) break;

            char *key = malloc((size_t)k_len + 1);
            void *data = v_len > 0 ? malloc(v_len) : NULL;
            if (!key || (v_len > 0 && !data)) {
                free(key); free(data);
                break;
            }
            if (wal_read_full(fd, key, k_len) != (ssize_t)k_len) {
                free(key); free(data);
                break;
            }
            if (v_len > 0 && wal_read_full(fd, data, v_len) != (ssize_t)v_len) {
                free(key); free(data);
                break;
            }
            key[k_len] = '\0';

            engine_put_raw(db, key, (ValueType)type, data, v_len);
            free(key); free(data);
            valid_end += 12 + (off_t)k_len + v_len;
        }
    }

    // Self-heal: drop any torn/corrupt tail so future appends stay parseable
    if (ftruncate(fd, valid_end) != 0) {
        // Best effort; a corrupt tail would be re-detected on next recovery.
    }
    close(fd);
}

void* wal_start_logger(CoreEngine *db, const char *path) {
    (void)db;
    WalContext *ctx = calloc(1, sizeof(WalContext));
    if (!ctx) return NULL;

    crc32_init_table();

    const char *sync_mode = getenv("ZETA_WAL_SYNC_MODE");
    ctx->sync_always = (sync_mode && strcasecmp(sync_mode, "always") == 0);

    ctx->fd = open(path, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (ctx->fd < 0) {
        fprintf(stderr,
                "[WAL] FATAL: cannot open WAL file '%s' for writing: %s\n"
                "[WAL] All write requests will be rejected (500 \"write failed\") "
                "until this is fixed; reads still work but durability is OFF.\n"
                "[WAL] Fix: make the WAL directory writable by the server user, e.g.\n"
                "[WAL]   docker run --rm -v <volume>:/data alpine chown -R 100:101 /data\n"
                "[WAL]   (also check the disk is not full or mounted read-only)\n",
                path, strerror(errno));
        free(ctx);
        return NULL;
    }

    // Brand-new WAL: write the v2 magic so recovery recognizes the format.
    // (Existing legacy files keep their format until the first checkpoint.)
    if (lseek(ctx->fd, 0, SEEK_END) == 0) {
        uint32_t magic = WAL_V2_MAGIC;
        if (safe_write(ctx->fd, &magic, sizeof(magic))) {
            fdatasync(ctx->fd);
        }
    }

    ctx->running = true;

    ctx->buffer_a.data = malloc(BUFFER_SIZE);
    ctx->buffer_b.data = malloc(BUFFER_SIZE);
    if (!ctx->buffer_a.data || !ctx->buffer_b.data) {
        fprintf(stderr, "[WAL] FATAL: out of memory allocating WAL buffers.\n");
        free(ctx->buffer_a.data);
        free(ctx->buffer_b.data);
        close(ctx->fd);
        free(ctx);
        return NULL;
    }

    ctx->buffer_a.offset = 0;
    ctx->buffer_a.capacity = BUFFER_SIZE;
    ctx->buffer_b.offset = 0;
    ctx->buffer_b.capacity = BUFFER_SIZE;

    ctx->active_buf = &ctx->buffer_a;
    ctx->flush_buf = &ctx->buffer_b;
    ctx->appended_bytes = 0;
    ctx->flushed_bytes = 0;
    ctx->synced_bytes = 0;
    ctx->write_failed = false;
    ctx->write_errors = 0;

    pthread_mutex_init(&ctx->mutex, NULL);
    pthread_mutex_init(&ctx->io_mutex, NULL);
    pthread_cond_init(&ctx->flush_cond, NULL);
    pthread_cond_init(&ctx->sync_cond, NULL);

    pthread_create(&ctx->thread, NULL, wal_background_flush_loop, ctx);
    return ctx;
}

void wal_stop_logger(void *ctx_ptr) {
    WalContext *ctx = (WalContext*)ctx_ptr;
    if (!ctx) return;

    __atomic_store_n(&ctx->running, false, __ATOMIC_RELEASE);
    pthread_cond_signal(&ctx->flush_cond); // Wake up thread to finish last writes
    pthread_cond_broadcast(&ctx->sync_cond); // Release any always-mode waiters
    pthread_join(ctx->thread, NULL);

    // Flush any remaining data from both active and flush buffers
    if (ctx->flush_buf->offset > 0) {
        safe_write(ctx->fd, ctx->flush_buf->data, ctx->flush_buf->offset);
    }
    if (ctx->active_buf->offset > 0) {
        safe_write(ctx->fd, ctx->active_buf->data, ctx->active_buf->offset);
    }
    fdatasync(ctx->fd);

    close(ctx->fd);
    free(ctx->buffer_a.data);
    free(ctx->buffer_b.data);
    pthread_mutex_destroy(&ctx->mutex);
    pthread_mutex_destroy(&ctx->io_mutex);
    pthread_cond_destroy(&ctx->flush_cond);
    pthread_cond_destroy(&ctx->sync_cond);
    free(ctx);
}

bool wal_append(void *ctx_ptr, const char *key, ValueType type, const void *data, size_t size, uint64_t version) {
    WalContext *ctx = (WalContext*)ctx_ptr;
    if (!ctx || !key) return false;
    if (!__atomic_load_n(&ctx->running, __ATOMIC_RELAXED)) return false;

    size_t k_len_raw = strlen(key);
    if (k_len_raw > WAL_MAX_KEY_LEN || size > WAL_MAX_VALUE_LEN) {
        return false; // Exceeds WAL limits (1MB key, 16MB value)
    }

    uint32_t k_len = (uint32_t)k_len_raw;
    uint32_t v_len = (uint32_t)size;
    uint32_t v_type = (uint32_t)type;
    size_t total_size = WAL_HEADER_SIZE + (size_t)k_len + v_len;

    if (total_size >= BUFFER_SIZE) {
        // Oversized record: doesn't fit the double buffer, so write it
        // synchronously. Holding ctx->mutex for the whole operation keeps it
        // ordered after every previously appended record, and io_mutex keeps
        // it from interleaving with the background flusher's write.
        char *temp_buf = malloc(total_size);
        if (!temp_buf) return false;
        wal_encode_record(temp_buf, k_len, v_len, v_type, key, data, version);

        pthread_mutex_lock(&ctx->mutex);
        uint64_t prior_end = ctx->appended_bytes;
        ctx->appended_bytes += total_size;
        pthread_cond_signal(&ctx->flush_cond); // wake the flusher to drain prior records

        // Wait until all previously buffered records are durable so this
        // record cannot overtake them in the file.
        while (ctx->synced_bytes < prior_end && !ctx->write_failed &&
               __atomic_load_n(&ctx->running, __ATOMIC_RELAXED)) {
            pthread_cond_wait(&ctx->sync_cond, &ctx->mutex);
        }

        pthread_mutex_lock(&ctx->io_mutex);
        bool ok = safe_write(ctx->fd, temp_buf, total_size);
        if (ok) {
            fdatasync(ctx->fd);
            ctx->flushed_bytes = ctx->appended_bytes;
            ctx->synced_bytes = ctx->appended_bytes;
            pthread_cond_broadcast(&ctx->sync_cond);
        } else {
            ctx->write_failed = true;
            ctx->write_errors++;
        }
        pthread_mutex_unlock(&ctx->io_mutex);
        pthread_mutex_unlock(&ctx->mutex);
        free(temp_buf);
        return ok;
    }

    pthread_mutex_lock(&ctx->mutex);

    while (ctx->active_buf->offset > ctx->active_buf->capacity - total_size) {
        // Trigger immediate flush
        pthread_cond_signal(&ctx->flush_cond);

        // Unlock and yield to let other tasks / WAL thread run
        pthread_mutex_unlock(&ctx->mutex);
        if (!__atomic_load_n(&ctx->running, __ATOMIC_RELAXED)) {
            // Logger is shutting down and will not drain this buffer. Drop the
            // record rather than writing it directly: a synchronous write here
            // could land in the file BEFORE older still-buffered records and
            // scramble the recovery order.
            return false;
        }
        if (yield_callback) {
            yield_callback();
        } else {
            usleep(50);
        }
        pthread_mutex_lock(&ctx->mutex);
    }

    char *dest = ctx->active_buf->data + ctx->active_buf->offset;
    wal_encode_record(dest, k_len, v_len, v_type, key, data, version);
    ctx->active_buf->offset += total_size;
    ctx->appended_bytes += total_size;
    uint64_t my_end = ctx->appended_bytes;

    bool need_sync = ctx->sync_always;
    if (need_sync) {
        pthread_cond_signal(&ctx->flush_cond);
    }

    while (need_sync && ctx->synced_bytes < my_end &&
           __atomic_load_n(&ctx->running, __ATOMIC_RELAXED)) {
        pthread_cond_wait(&ctx->sync_cond, &ctx->mutex);
    }

    bool ok = !ctx->write_failed;
    pthread_mutex_unlock(&ctx->mutex);
    return ok;
}

// ---- Checkpointing ----

typedef struct {
    char *buf;
    size_t len;
    size_t cap;
    bool oom;
} CheckpointCtx;

static void checkpoint_scan_cb(const char *key, const RawValue *val, void *user_data) {
    CheckpointCtx *c = (CheckpointCtx*)user_data;
    if (c->oom || !key) return;

    size_t k_len = strlen(key);
    if (k_len > WAL_MAX_KEY_LEN || val->size > WAL_MAX_VALUE_LEN) return;

    size_t total = WAL_HEADER_SIZE + k_len + val->size;
    if (c->len + total > c->cap) {
        size_t ncap = c->cap ? c->cap * 2 : 1024 * 1024;
        while (ncap < c->len + total) ncap *= 2;
        char *nb = realloc(c->buf, ncap);
        if (!nb) {
            c->oom = true;
            return;
        }
        c->buf = nb;
        c->cap = ncap;
    }

    wal_encode_record(c->buf + c->len, (uint32_t)k_len, (uint32_t)val->size,
                      (uint32_t)val->type, key, val->data, val->version);
    c->len += total;
}

bool wal_checkpoint(CoreEngine *db, const char *path) {
    if (!db || !path) return false;

    CheckpointCtx cctx = {0};
    engine_scan(db, &cctx, checkpoint_scan_cb);

    if (cctx.oom) {
        free(cctx.buf);
        return false;
    }

    char tmp_path[512];
    snprintf(tmp_path, sizeof(tmp_path), "%s.checkpoint.tmp", path);

    int fd = open(tmp_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        free(cctx.buf);
        return false;
    }

    uint32_t magic = WAL_V2_MAGIC;
    bool ok = safe_write(fd, &magic, sizeof(magic)) &&
              (cctx.len == 0 || safe_write(fd, cctx.buf, cctx.len));
    if (ok) {
        fdatasync(fd);
    }
    close(fd);
    free(cctx.buf);

    if (!ok || rename(tmp_path, path) != 0) {
        unlink(tmp_path);
        return false;
    }

    // Best-effort directory fsync so the rename itself is durable
    char dir_buf[512];
    snprintf(dir_buf, sizeof(dir_buf), "%s", path);
    char *slash = strrchr(dir_buf, '/');
    if (slash) {
        *slash = '\0';
        int dfd = open(dir_buf[0] ? dir_buf : ".", O_RDONLY);
        if (dfd >= 0) {
            fdatasync(dfd);
            close(dfd);
        }
    }
    return true;
}

#define _GNU_SOURCE
#include "engine.h"
#include "wal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <sched.h>
#include <pthread.h>
#include <fnmatch.h>

#define NUM_SHARDS ENGINE_MAX_SHARDS
#define INITIAL_BUCKETS_PER_SHARD 64
#define MAX_BUCKETS_PER_SHARD (1u << 22)

typedef struct KeyValueNode {
    char *key;
    RawValue value;
    struct KeyValueNode *next;
} KeyValueNode;

typedef struct {
    KeyValueNode *node;
    const char *suffix;
} SuffixEntry;

typedef struct {
    KeyValueNode **buckets;
    uint32_t bucket_count;
    uint32_t count; // live keys in this shard (guarded by lock)
    uint32_t lock;
} DbShard;

struct CoreEngine {
    DbShard shards[NUM_SHARDS];
    void *wal_context; // Managed by wal module
    char *wal_path;
    uint64_t num_gets;
    uint64_t num_get_misses;
    uint64_t num_puts;
    uint64_t num_deletes;
    uint64_t num_cas_success;
    uint64_t num_cas_conflict;
    uint64_t total_keys;
    uint64_t total_value_bytes;
    uint64_t keys_per_shard[NUM_SHARDS];

    pthread_rwlock_t index_lock;
    KeyValueNode **prefix_array;
    size_t prefix_count;
    size_t prefix_capacity;

    SuffixEntry *suffix_array;
    size_t suffix_count;
    size_t suffix_capacity;

    bool secondary_index_enabled;
};

static inline void spin_lock(volatile uint32_t *lock) {
    while (__atomic_test_and_set(lock, __ATOMIC_ACQUIRE)) {
        #if defined(__x86_64__) || defined(__i386__)
        __builtin_ia32_pause();
        #endif
        sched_yield();
    }
}

static inline void spin_unlock(volatile uint32_t *lock) {
    __atomic_clear(lock, __ATOMIC_RELEASE);
}

static uint64_t hash_key(const char *str) {
    uint64_t hash = 5381;
    int c;
    while ((c = (unsigned char)*str++)) {
        hash = ((hash << 5) + hash) + c;
    }
    return hash;
}

static inline uint32_t bucket_index(uint64_t h, uint32_t bucket_count) {
    return (uint32_t)((h / NUM_SHARDS) % bucket_count);
}

// Double the bucket array when the shard's load factor exceeds 2.
// Called with the shard lock held; allocation failure keeps the old table.
static void shard_maybe_grow(DbShard *shard) {
    if ((uint64_t)(shard->count + 1) <= (uint64_t)shard->bucket_count * 2) return;
    if (shard->bucket_count >= MAX_BUCKETS_PER_SHARD) return;

    uint32_t new_count = shard->bucket_count * 2;
    KeyValueNode **new_buckets = calloc(new_count, sizeof(KeyValueNode *));
    if (!new_buckets) return; // keep the old table; chains just get longer

    for (uint32_t b = 0; b < shard->bucket_count; b++) {
        KeyValueNode *n = shard->buckets[b];
        while (n) {
            KeyValueNode *next = n->next;
            uint32_t bi = bucket_index(hash_key(n->key), new_count);
            n->next = new_buckets[bi];
            new_buckets[bi] = n;
            n = next;
        }
    }
    free(shard->buckets);
    shard->buckets = new_buckets;
    shard->bucket_count = new_count;
}

static void index_add_node(CoreEngine *db, KeyValueNode *node) {
    if (!db->secondary_index_enabled) return;

    pthread_rwlock_wrlock(&db->index_lock);

    size_t len = strlen(node->key);

    // Grow both arrays up front so a realloc failure can't leave the index
    // half-populated (node in prefix_array but missing suffixes, or vice
    // versa). On failure the node stays reachable via the hash table only.
    if (db->prefix_count >= db->prefix_capacity) {
        size_t new_capacity = db->prefix_capacity == 0 ? 1024 : db->prefix_capacity * 2;
        KeyValueNode **new_array = realloc(db->prefix_array, new_capacity * sizeof(KeyValueNode *));
        if (!new_array) {
            pthread_rwlock_unlock(&db->index_lock);
            return;
        }
        db->prefix_array = new_array;
        db->prefix_capacity = new_capacity;
    }
    if (db->suffix_count + len > db->suffix_capacity) {
        size_t need = db->suffix_count + len;
        size_t new_capacity = db->suffix_capacity == 0 ? 4096 : db->suffix_capacity;
        while (new_capacity < need) new_capacity *= 2;
        SuffixEntry *new_array = realloc(db->suffix_array, new_capacity * sizeof(SuffixEntry));
        if (!new_array) {
            pthread_rwlock_unlock(&db->index_lock);
            return;
        }
        db->suffix_array = new_array;
        db->suffix_capacity = new_capacity;
    }

    // 1. Add to prefix_array
    // Find insertion index (first element >= node->key)
    size_t low = 0;
    size_t high = db->prefix_count;
    while (low < high) {
        size_t mid = low + (high - low) / 2;
        if (strcmp(db->prefix_array[mid]->key, node->key) >= 0) {
            high = mid;
        } else {
            low = mid + 1;
        }
    }
    size_t insert_idx = low;

    // Shift elements
    if (insert_idx < db->prefix_count) {
        memmove(&db->prefix_array[insert_idx + 1], &db->prefix_array[insert_idx],
                (db->prefix_count - insert_idx) * sizeof(KeyValueNode *));
    }
    db->prefix_array[insert_idx] = node;
    db->prefix_count++;

    // 2. Add all suffixes to suffix_array (capacity was ensured up front)
    for (size_t j = 0; j < len; j++) {
        const char *suff = node->key + j;

        // Find insertion index in suffix_array
        size_t slow = 0;
        size_t shigh = db->suffix_count;
        while (slow < shigh) {
            size_t smid = slow + (shigh - slow) / 2;
            if (strcmp(db->suffix_array[smid].suffix, suff) >= 0) {
                shigh = smid;
            } else {
                slow = smid + 1;
            }
        }
        size_t s_insert_idx = slow;

        if (s_insert_idx < db->suffix_count) {
            memmove(&db->suffix_array[s_insert_idx + 1], &db->suffix_array[s_insert_idx],
                    (db->suffix_count - s_insert_idx) * sizeof(SuffixEntry));
        }
        db->suffix_array[s_insert_idx].node = node;
        db->suffix_array[s_insert_idx].suffix = suff;
        db->suffix_count++;
    }

    pthread_rwlock_unlock(&db->index_lock);
}

static void index_remove_node(CoreEngine *db, const char *key) {
    if (!db->secondary_index_enabled) return;

    pthread_rwlock_wrlock(&db->index_lock);

    // 1. Remove from prefix_array
    size_t low = 0;
    size_t high = db->prefix_count;
    size_t found_idx = db->prefix_count;
    while (low < high) {
        size_t mid = low + (high - low) / 2;
        int cmp = strcmp(db->prefix_array[mid]->key, key);
        if (cmp == 0) {
            found_idx = mid;
            break;
        } else if (cmp > 0) {
            high = mid;
        } else {
            low = mid + 1;
        }
    }

    if (found_idx < db->prefix_count) {
        memmove(&db->prefix_array[found_idx], &db->prefix_array[found_idx + 1],
                (db->prefix_count - found_idx - 1) * sizeof(KeyValueNode *));
        db->prefix_count--;
    }

    // 2. Remove suffixes from suffix_array
    size_t new_suffix_count = 0;
    for (size_t i = 0; i < db->suffix_count; i++) {
        if (strcmp(db->suffix_array[i].node->key, key) == 0) {
            continue;
        }
        if (new_suffix_count != i) {
            db->suffix_array[new_suffix_count] = db->suffix_array[i];
        }
        new_suffix_count++;
    }
    db->suffix_count = new_suffix_count;

    pthread_rwlock_unlock(&db->index_lock);
}

CoreEngine* engine_init(const char *wal_path) {
    CoreEngine *db = calloc(1, sizeof(CoreEngine));
    if (!db) return NULL;

    db->wal_path = strdup(wal_path);
    if (!db->wal_path) {
        free(db);
        return NULL;
    }

    // Secondary index can be disabled to trade query speed for write speed
    // (ZETA_SECONDARY_INDEX=0). Searches fall back to full scans when off.
    const char *idx_env = getenv("ZETA_SECONDARY_INDEX");
    db->secondary_index_enabled = !(idx_env && (strcmp(idx_env, "0") == 0 || strcasecmp(idx_env, "false") == 0));

    pthread_rwlockattr_t attr;
    pthread_rwlockattr_init(&attr);
#if defined(__GLIBC__) && !defined(__UCLIBC__)
    pthread_rwlockattr_setkind_np(&attr, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
#endif
    pthread_rwlock_init(&db->index_lock, &attr);
    pthread_rwlockattr_destroy(&attr);

    for (int s = 0; s < NUM_SHARDS; s++) {
        db->shards[s].buckets = calloc(INITIAL_BUCKETS_PER_SHARD, sizeof(KeyValueNode *));
        if (!db->shards[s].buckets) {
            for (int i = 0; i < s; i++) free(db->shards[i].buckets);
            free(db->wal_path);
            free(db);
            return NULL;
        }
        db->shards[s].bucket_count = INITIAL_BUCKETS_PER_SHARD;
    }

    // First, recover from disk
    wal_recover(db, wal_path);

    // Then, start the async logging system
    db->wal_context = wal_start_logger(db, wal_path);
    if (!db->wal_context) {
        fprintf(stderr, "[Engine] WARNING: WAL logger failed to start (see [WAL] messages above). "
                        "The server will reject all writes until the WAL location is writable.\n");
    }
    return db;
}

// Core write path shared by put / cas_put / raw recovery variants.
//  - expected_version: if non-NULL, the write only applies when the current
//    version matches (CAS). A mismatch bumps num_cas_conflict when count_cas.
//  - assign_version: if non-NULL, the new node gets exactly this version;
//    otherwise versions are bumped (new keys start at 1).
//  - size == 0 means tombstone (delete).
static bool engine_apply(CoreEngine *db, const char *key, ValueType type, const void *data, size_t size,
                         const uint64_t *expected_version, const uint64_t *assign_version,
                         bool count_cas, uint64_t *out_version) {
    if (!db || !key) return false;
    if (size > ENGINE_MAX_VALUE_LEN) return false;
    if (strlen(key) > ENGINE_MAX_KEY_LEN) return false;
    if (size > 0 && !data) return false;

    uint64_t h = hash_key(key);
    unsigned int shard_idx = h % NUM_SHARDS;
    DbShard *shard = &db->shards[shard_idx];

    spin_lock(&shard->lock);

    // Tombstone: size == 0 deletes the key (used by WAL recovery)
    if (size == 0) {
        unsigned int bucket_idx = bucket_index(h, shard->bucket_count);
        KeyValueNode *curr = shard->buckets[bucket_idx];
        KeyValueNode *prev = NULL;
        while (curr) {
            if (strcmp(curr->key, key) == 0) {
                if (prev) {
                    prev->next = curr->next;
                } else {
                    shard->buckets[bucket_idx] = curr->next;
                }
                __atomic_fetch_sub(&db->total_keys, 1, __ATOMIC_RELAXED);
                __atomic_fetch_sub(&db->keys_per_shard[shard_idx], 1, __ATOMIC_RELAXED);
                __atomic_fetch_sub(&db->total_value_bytes, curr->value.size, __ATOMIC_RELAXED);
                index_remove_node(db, key);
                if (out_version) *out_version = curr->value.version + 1;
                free(curr->key);
                free(curr->value.data);
                free(curr);
                shard->count--;
                break;
            }
            prev = curr;
            curr = curr->next;
        }
        spin_unlock(&shard->lock);
        return true;
    }

    unsigned int bucket_idx = bucket_index(h, shard->bucket_count);
    KeyValueNode *curr = shard->buckets[bucket_idx];

    while (curr) {
        if (strcmp(curr->key, key) == 0) {
            if (expected_version && curr->value.version != *expected_version) {
                if (count_cas) {
                    __atomic_fetch_add(&db->num_cas_conflict, 1, __ATOMIC_RELAXED);
                }
                spin_unlock(&shard->lock);
                return false; // Version conflict!
            }
            void *new_data = malloc(size);
            if (!new_data) {
                spin_unlock(&shard->lock);
                return false;
            }
            memcpy(new_data, data, size);

            size_t old_size = curr->value.size;
            void *old_data;
            // Swap under the index write-lock so concurrent searches never see a freed value
            pthread_rwlock_wrlock(&db->index_lock);
            old_data = curr->value.data;
            curr->value.data = new_data;
            curr->value.size = size;
            curr->value.type = type;
            curr->value.version = assign_version ? *assign_version : curr->value.version + 1;
            pthread_rwlock_unlock(&db->index_lock);

            if (count_cas) {
                __atomic_fetch_add(&db->num_cas_success, 1, __ATOMIC_RELAXED);
            }
            if (out_version) *out_version = curr->value.version;
            if (size >= old_size) {
                __atomic_fetch_add(&db->total_value_bytes, size - old_size, __ATOMIC_RELAXED);
            } else {
                __atomic_fetch_sub(&db->total_value_bytes, old_size - size, __ATOMIC_RELAXED);
            }
            spin_unlock(&shard->lock);
            free(old_data);
            return true;
        }
        curr = curr->next;
    }

    // Key does not exist: a CAS write may only create it when the caller
    // expects "absent" (expected_version == 0). Any other expected version
    // is a conflict.
    if (expected_version && *expected_version != 0) {
        if (count_cas) {
            __atomic_fetch_add(&db->num_cas_conflict, 1, __ATOMIC_RELAXED);
        }
        spin_unlock(&shard->lock);
        return false;
    }

    // Insert a new node
    shard_maybe_grow(shard);
    bucket_idx = bucket_index(h, shard->bucket_count);

    KeyValueNode *new_node = malloc(sizeof(KeyValueNode));
    if (!new_node) {
        spin_unlock(&shard->lock);
        return false;
    }
    new_node->key = strdup(key);
    if (!new_node->key) {
        free(new_node);
        spin_unlock(&shard->lock);
        return false;
    }
    new_node->value.type = type;
    new_node->value.size = size;
    if (size > 0) {
        new_node->value.data = malloc(size);
        if (!new_node->value.data) {
            free(new_node->key);
            free(new_node);
            spin_unlock(&shard->lock);
            return false;
        }
        memcpy(new_node->value.data, data, size);
    } else {
        new_node->value.data = NULL;
    }
    new_node->value.version = assign_version ? *assign_version : 1;
    new_node->next = shard->buckets[bucket_idx];
    shard->buckets[bucket_idx] = new_node;
    shard->count++;
    __atomic_fetch_add(&db->total_keys, 1, __ATOMIC_RELAXED);
    __atomic_fetch_add(&db->keys_per_shard[shard_idx], 1, __ATOMIC_RELAXED);
    __atomic_fetch_add(&db->total_value_bytes, size, __ATOMIC_RELAXED);
    if (count_cas) {
        __atomic_fetch_add(&db->num_cas_success, 1, __ATOMIC_RELAXED);
    }
    index_add_node(db, new_node);
    spin_unlock(&shard->lock);
    if (out_version) *out_version = new_node->value.version;
    return true;
}

bool engine_put_raw(CoreEngine *db, const char *key, ValueType type, const void *data, size_t size) {
    return engine_apply(db, key, type, data, size, NULL, NULL, false, NULL);
}

bool engine_put_raw_versioned(CoreEngine *db, const char *key, ValueType type, const void *data, size_t size, uint64_t version) {
    return engine_apply(db, key, type, data, size, NULL, &version, false, NULL);
}

bool engine_put(CoreEngine *db, const char *key, ValueType type, const void *data, size_t size) {
    if (!db || !key || strlen(key) > ENGINE_MAX_KEY_LEN || size > ENGINE_MAX_VALUE_LEN) {
        return false;
    }
    __atomic_fetch_add(&db->num_puts, 1, __ATOMIC_RELAXED);
    uint64_t new_version = 0;
    // 1. Update Memory
    if (!engine_apply(db, key, type, data, size, NULL, NULL, false, &new_version)) {
        return false;
    }
    // 2. Queue for Persistence (returns false if the record could not be written)
    if (!wal_append(db->wal_context, key, type, data, size, new_version)) {
        return false;
    }
    return true;
}

bool engine_cas_put(CoreEngine *db, const char *key, ValueType type, const void *data, size_t size, uint64_t expected_version) {
    if (!db || !key || strlen(key) > ENGINE_MAX_KEY_LEN || size > ENGINE_MAX_VALUE_LEN) {
        return false;
    }
    __atomic_fetch_add(&db->num_puts, 1, __ATOMIC_RELAXED);
    uint64_t new_version = 0;
    if (!engine_apply(db, key, type, data, size, &expected_version, NULL, true, &new_version)) {
        return false;
    }
    // Queue for WAL persistence
    if (!wal_append(db->wal_context, key, type, data, size, new_version)) {
        return false;
    }
    return true;
}

static pthread_key_t tl_cleanup_key;
static pthread_once_t tl_cleanup_once = PTHREAD_ONCE_INIT;

static void tl_cleanup_destructor(void *ptr) {
    if (ptr) {
        RawValue *val = (RawValue*)ptr;
        free(val->data);
        free(val);
    }
}

static void init_tl_cleanup_key() {
    pthread_key_create(&tl_cleanup_key, tl_cleanup_destructor);
}

RawValue* engine_get(CoreEngine *db, const char *key) {
    if (!db || !key) return NULL;
    __atomic_fetch_add(&db->num_gets, 1, __ATOMIC_RELAXED);
    uint64_t h = hash_key(key);
    unsigned int shard_idx = h % NUM_SHARDS;

    DbShard *shard = &db->shards[shard_idx];

    spin_lock(&shard->lock);
    unsigned int bucket_idx = bucket_index(h, shard->bucket_count);
    KeyValueNode *curr = shard->buckets[bucket_idx];
    while (curr) {
        if (strcmp(curr->key, key) == 0) {
            pthread_once(&tl_cleanup_once, init_tl_cleanup_key);
            RawValue *tl_value = (RawValue*)pthread_getspecific(tl_cleanup_key);
            if (!tl_value) {
                tl_value = calloc(1, sizeof(RawValue));
                if (!tl_value) {
                    spin_unlock(&shard->lock);
                    return NULL;
                }
                pthread_setspecific(tl_cleanup_key, tl_value);
            }
            tl_value->type = curr->value.type;
            tl_value->version = curr->value.version;
            if (curr->value.size > 0 && curr->value.data) {
                void *new_data = realloc(tl_value->data, curr->value.size);
                if (!new_data) {
                    spin_unlock(&shard->lock);
                    return NULL;
                }
                tl_value->data = new_data;
                memcpy(tl_value->data, curr->value.data, curr->value.size);
                tl_value->size = curr->value.size;
            } else {
                tl_value->size = 0;
            }
            spin_unlock(&shard->lock);
            return tl_value;
        }
        curr = curr->next;
    }
    spin_unlock(&shard->lock);
    __atomic_fetch_add(&db->num_get_misses, 1, __ATOMIC_RELAXED);
    return NULL;
}

bool engine_exists(CoreEngine *db, const char *key) {
    if (!db || !key) return false;
    __atomic_fetch_add(&db->num_gets, 1, __ATOMIC_RELAXED);
    uint64_t h = hash_key(key);
    unsigned int shard_idx = h % NUM_SHARDS;

    DbShard *shard = &db->shards[shard_idx];

    spin_lock(&shard->lock);
    unsigned int bucket_idx = bucket_index(h, shard->bucket_count);
    KeyValueNode *curr = shard->buckets[bucket_idx];
    while (curr) {
        if (strcmp(curr->key, key) == 0) {
            spin_unlock(&shard->lock);
            return true;
        }
        curr = curr->next;
    }
    spin_unlock(&shard->lock);
    __atomic_fetch_add(&db->num_get_misses, 1, __ATOMIC_RELAXED);
    return false;
}

void engine_shutdown(CoreEngine *db) {
    if (!db) return;

    // Stop logging first so no new items can be added and everything is flushed
    wal_stop_logger(db->wal_context);
    db->wal_context = NULL;

    // Compact the WAL into a snapshot of the live state (unless disabled)
    const char *cp_env = getenv("ZETA_CHECKPOINT_ON_SHUTDOWN");
    bool checkpoint = !(cp_env && (strcmp(cp_env, "0") == 0 || strcasecmp(cp_env, "false") == 0));
    if (checkpoint && db->wal_path) {
        wal_checkpoint(db, db->wal_path);
    }

    for (int s = 0; s < NUM_SHARDS; s++) {
        DbShard *shard = &db->shards[s];
        spin_lock(&shard->lock);
        for (uint32_t i = 0; i < shard->bucket_count; i++) {
            KeyValueNode *curr = shard->buckets[i];
            while (curr) {
                KeyValueNode *next = curr->next;
                free(curr->key);
                free(curr->value.data);
                free(curr);
                curr = next;
            }
        }
        free(shard->buckets);
        shard->buckets = NULL;
        spin_unlock(&shard->lock);
    }
    pthread_rwlock_destroy(&db->index_lock);
    free(db->prefix_array);
    free(db->suffix_array);
    free(db->wal_path);
    free(db);
}

void engine_scan(CoreEngine *db, void *user_data, void (*cb)(const char *key, const RawValue *val, void *user_data)) {
    if (!db || !cb) return;
    for (int s = 0; s < NUM_SHARDS; s++) {
        DbShard *shard = &db->shards[s];
        spin_lock(&shard->lock);
        for (uint32_t i = 0; i < shard->bucket_count; i++) {
            KeyValueNode *curr = shard->buckets[i];
            while (curr) {
                cb(curr->key, &curr->value, user_data);
                curr = curr->next;
            }
        }
        spin_unlock(&shard->lock);
    }
}

bool engine_delete(CoreEngine *db, const char *key) {
    if (!db || !key) return false;
    __atomic_fetch_add(&db->num_deletes, 1, __ATOMIC_RELAXED);
    uint64_t h = hash_key(key);
    unsigned int shard_idx = h % NUM_SHARDS;

    DbShard *shard = &db->shards[shard_idx];

    spin_lock(&shard->lock);
    unsigned int bucket_idx = bucket_index(h, shard->bucket_count);
    KeyValueNode *curr = shard->buckets[bucket_idx];
    KeyValueNode *prev = NULL;

    while (curr) {
        if (strcmp(curr->key, key) == 0) {
            if (prev) {
                prev->next = curr->next;
            } else {
                shard->buckets[bucket_idx] = curr->next;
            }
            __atomic_fetch_sub(&db->total_keys, 1, __ATOMIC_RELAXED);
            __atomic_fetch_sub(&db->keys_per_shard[shard_idx], 1, __ATOMIC_RELAXED);
            __atomic_fetch_sub(&db->total_value_bytes, curr->value.size, __ATOMIC_RELAXED);
            index_remove_node(db, key);
            uint64_t tombstone_version = curr->value.version + 1;
            free(curr->key);
            free(curr->value.data);
            free(curr);
            shard->count--;
            spin_unlock(&shard->lock);

            // Queue for WAL persistence with size 0 as tombstone. A failed
            // append means the delete is not durable; report it so callers
            // don't treat this as a clean success.
            return wal_append(db->wal_context, key, VAL_STRING, "", 0, tombstone_version);
        }
        prev = curr;
        curr = curr->next;
    }
    spin_unlock(&shard->lock);
    return false;
}

void engine_get_stats(CoreEngine *db, EngineStats *stats) {
    if (!db || !stats) return;
    stats->num_gets = __atomic_load_n(&db->num_gets, __ATOMIC_RELAXED);
    stats->num_get_misses = __atomic_load_n(&db->num_get_misses, __ATOMIC_RELAXED);
    stats->num_puts = __atomic_load_n(&db->num_puts, __ATOMIC_RELAXED);
    stats->num_deletes = __atomic_load_n(&db->num_deletes, __ATOMIC_RELAXED);
    stats->num_cas_success = __atomic_load_n(&db->num_cas_success, __ATOMIC_RELAXED);
    stats->num_cas_conflict = __atomic_load_n(&db->num_cas_conflict, __ATOMIC_RELAXED);
    stats->total_keys = __atomic_load_n(&db->total_keys, __ATOMIC_RELAXED);
    stats->total_value_bytes = __atomic_load_n(&db->total_value_bytes, __ATOMIC_RELAXED);
    for (int i = 0; i < NUM_SHARDS; i++) {
        stats->keys_per_shard[i] = __atomic_load_n(&db->keys_per_shard[i], __ATOMIC_RELAXED);
    }
}

bool engine_index_is_sorted(CoreEngine *db) {
    if (!db) return false;
    pthread_rwlock_rdlock(&db->index_lock);
    bool sorted = true;
    for (size_t i = 1; i < db->prefix_count; i++) {
        if (strcmp(db->prefix_array[i - 1]->key, db->prefix_array[i]->key) > 0) {
            sorted = false;
            break;
        }
    }
    pthread_rwlock_unlock(&db->index_lock);
    return sorted;
}

static int cmp_node_ptrs(const void *a, const void *b) {
    const KeyValueNode *na = *(const KeyValueNode **)a;
    const KeyValueNode *nb = *(const KeyValueNode **)b;
    if (na < nb) return -1;
    if (na > nb) return 1;
    return 0;
}

static void search_prefix(CoreEngine *db, const char *q, void *user_data, void (*cb)(const char *key, const RawValue *val, void *user_data)) {
    pthread_rwlock_rdlock(&db->index_lock);
    size_t len = strlen(q);
    size_t low = 0;
    size_t high = db->prefix_count;
    size_t found_idx = db->prefix_count;

    while (low < high) {
        size_t mid = low + (high - low) / 2;
        int cmp = strncmp(db->prefix_array[mid]->key, q, len);
        if (cmp >= 0) {
            if (cmp == 0) {
                found_idx = mid;
            }
            high = mid;
        } else {
            low = mid + 1;
        }
    }

    if (found_idx < db->prefix_count) {
        for (size_t i = found_idx; i < db->prefix_count; i++) {
            if (strncmp(db->prefix_array[i]->key, q, len) != 0) {
                break;
            }
            cb(db->prefix_array[i]->key, &db->prefix_array[i]->value, user_data);
        }
    }
    pthread_rwlock_unlock(&db->index_lock);
}

static void search_substring(CoreEngine *db, const char *q, void *user_data, void (*cb)(const char *key, const RawValue *val, void *user_data)) {
    pthread_rwlock_rdlock(&db->index_lock);
    size_t len = strlen(q);
    size_t low = 0;
    size_t high = db->suffix_count;
    size_t first_idx = db->suffix_count;

    while (low < high) {
        size_t mid = low + (high - low) / 2;
        int cmp = strncmp(db->suffix_array[mid].suffix, q, len);
        if (cmp >= 0) {
            if (cmp == 0) {
                first_idx = mid;
            }
            high = mid;
        } else {
            low = mid + 1;
        }
    }

    if (first_idx < db->suffix_count) {
        size_t last_idx = first_idx;
        while (last_idx < db->suffix_count && strncmp(db->suffix_array[last_idx].suffix, q, len) == 0) {
            last_idx++;
        }
        size_t match_count = last_idx - first_idx;
        if (match_count > 0) {
            KeyValueNode **matched_nodes = malloc(match_count * sizeof(KeyValueNode *));
            if (matched_nodes) {
                for (size_t i = 0; i < match_count; i++) {
                    matched_nodes[i] = db->suffix_array[first_idx + i].node;
                }
                qsort(matched_nodes, match_count, sizeof(KeyValueNode *), cmp_node_ptrs);
                KeyValueNode *last_node = NULL;
                for (size_t i = 0; i < match_count; i++) {
                    if (matched_nodes[i] != last_node) {
                        cb(matched_nodes[i]->key, &matched_nodes[i]->value, user_data);
                        last_node = matched_nodes[i];
                    }
                }
                free(matched_nodes);
            }
        }
    }
    pthread_rwlock_unlock(&db->index_lock);
}

static void search_suffix(CoreEngine *db, const char *q, void *user_data, void (*cb)(const char *key, const RawValue *val, void *user_data)) {
    pthread_rwlock_rdlock(&db->index_lock);
    size_t low = 0;
    size_t high = db->suffix_count;
    size_t first_idx = db->suffix_count;

    while (low < high) {
        size_t mid = low + (high - low) / 2;
        int cmp = strcmp(db->suffix_array[mid].suffix, q);
        if (cmp >= 0) {
            if (cmp == 0) {
                first_idx = mid;
            }
            high = mid;
        } else {
            low = mid + 1;
        }
    }

    if (first_idx < db->suffix_count) {
        size_t last_idx = first_idx;
        while (last_idx < db->suffix_count && strcmp(db->suffix_array[last_idx].suffix, q) == 0) {
            last_idx++;
        }
        size_t match_count = last_idx - first_idx;
        if (match_count > 0) {
            KeyValueNode **matched_nodes = malloc(match_count * sizeof(KeyValueNode *));
            if (matched_nodes) {
                for (size_t i = 0; i < match_count; i++) {
                    matched_nodes[i] = db->suffix_array[first_idx + i].node;
                }
                qsort(matched_nodes, match_count, sizeof(KeyValueNode *), cmp_node_ptrs);
                KeyValueNode *last_node = NULL;
                for (size_t i = 0; i < match_count; i++) {
                    if (matched_nodes[i] != last_node) {
                        cb(matched_nodes[i]->key, &matched_nodes[i]->value, user_data);
                        last_node = matched_nodes[i];
                    }
                }
                free(matched_nodes);
            }
        }
    }
    pthread_rwlock_unlock(&db->index_lock);
}

static void search_wildcard(CoreEngine *db, const char *q, void *user_data, void (*cb)(const char *key, const RawValue *val, void *user_data)) {
    pthread_rwlock_rdlock(&db->index_lock);

    // Wildcard optimization: Find static prefix before first wildcard char (*, ?, [)
    size_t static_len = 0;
    while (q[static_len] && q[static_len] != '*' && q[static_len] != '?' && q[static_len] != '[') {
        static_len++;
    }

    if (static_len > 0) {
        size_t low = 0;
        size_t high = db->prefix_count;
        size_t start_idx = db->prefix_count;

        while (low < high) {
            size_t mid = low + (high - low) / 2;
            if (strncmp(db->prefix_array[mid]->key, q, static_len) >= 0) {
                start_idx = mid;
                high = mid;
            } else {
                low = mid + 1;
            }
        }

        for (size_t i = start_idx; i < db->prefix_count; i++) {
            if (strncmp(db->prefix_array[i]->key, q, static_len) != 0) {
                break;
            }
            if (fnmatch(q, db->prefix_array[i]->key, 0) == 0) {
                cb(db->prefix_array[i]->key, &db->prefix_array[i]->value, user_data);
            }
        }
    } else {
        // Fallback to full prefix_array scan
        for (size_t i = 0; i < db->prefix_count; i++) {
            if (fnmatch(q, db->prefix_array[i]->key, 0) == 0) {
                cb(db->prefix_array[i]->key, &db->prefix_array[i]->value, user_data);
            }
        }
    }
    pthread_rwlock_unlock(&db->index_lock);
}

// Scan-based fallback used when the secondary index is disabled.
typedef struct {
    const char *q;
    size_t q_len;
    int mode; // 0=substring 1=prefix 2=suffix 3=wildcard
    void (*cb)(const char *key, const RawValue *val, void *user_data);
    void *user_data;
} ScanMatchCtx;

static void scan_match_cb(const char *key, const RawValue *val, void *user_data) {
    ScanMatchCtx *m = (ScanMatchCtx*)user_data;
    bool match = false;
    switch (m->mode) {
        case 1: match = (strncmp(key, m->q, m->q_len) == 0); break;
        case 2: {
            size_t klen = strlen(key);
            match = (klen >= m->q_len) && (strcmp(key + klen - m->q_len, m->q) == 0);
            break;
        }
        case 3: match = (fnmatch(m->q, key, 0) == 0); break;
        default: match = (strstr(key, m->q) != NULL); break;
    }
    if (match) {
        m->cb(key, val, m->user_data);
    }
}

static void search_scan_fallback(CoreEngine *db, const char *q, const char *type,
                                 void *user_data, void (*cb)(const char *key, const RawValue *val, void *user_data)) {
    ScanMatchCtx m;
    m.q = q;
    m.q_len = strlen(q);
    m.cb = cb;
    m.user_data = user_data;
    if (type && strcmp(type, "prefix") == 0) {
        m.mode = 1;
    } else if (type && strcmp(type, "suffix") == 0) {
        m.mode = 2;
    } else if (type && strcmp(type, "wildcard") == 0) {
        m.mode = 3;
    } else {
        m.mode = 0;
    }
    engine_scan(db, &m, scan_match_cb);
}

void engine_search(CoreEngine *db, const char *q, const char *type, void *user_data, void (*cb)(const char *key, const RawValue *val, void *user_data)) {
    if (!db || !q || !cb) return;

    if (!db->secondary_index_enabled) {
        search_scan_fallback(db, q, type, user_data, cb);
        return;
    }

    if (type && strcmp(type, "prefix") == 0) {
        search_prefix(db, q, user_data, cb);
    } else if (type && strcmp(type, "suffix") == 0) {
        search_suffix(db, q, user_data, cb);
    } else if (type && strcmp(type, "wildcard") == 0) {
        search_wildcard(db, q, user_data, cb);
    } else {
        search_substring(db, q, user_data, cb);
    }
}

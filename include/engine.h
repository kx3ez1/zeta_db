#ifndef ENGINE_H
#define ENGINE_H

#include <stddef.h>
#include <stdbool.h>
#include <stdint.h>

#define ENGINE_MAX_SHARDS 16

#define ENGINE_MAX_KEY_LEN (1024u * 1024u)         // 1MB
#define ENGINE_MAX_VALUE_LEN (16u * 1024u * 1024u) // 16MB

typedef enum
{
    VAL_INT,
    VAL_STRING,
    VAL_JSON_BLOB
} ValueType;

typedef struct
{
    ValueType type;
    size_t size;
    void *data;
    uint64_t version; // Monotonic version number for OCC (Optimistic Concurrency Control.)
} RawValue;

typedef struct {
    uint64_t num_gets;
    uint64_t num_get_misses;
    uint64_t num_puts;
    uint64_t num_deletes;
    uint64_t num_cas_success;
    uint64_t num_cas_conflict;
    uint64_t total_keys;
    uint64_t total_value_bytes;
    uint64_t keys_per_shard[ENGINE_MAX_SHARDS];
} EngineStats;

// Opaque handle for the database instance
typedef struct CoreEngine CoreEngine;

// Semantics:
//  - engine_put with size == 0 is a tombstone: it DELETES the key (this keeps
//    WAL replay trivial; the HTTP layer stores empty strings as 1 byte).
//  - engine_get returns a pointer to a thread-local buffer that is overwritten
//    by the next engine_get call on the same thread. Copy it if you need to
//    keep it across calls. Do NOT free it.
//  - Versions are persisted in the WAL and restored on recovery, so CAS
//    (compare-and-set) clients keep their version guarantees across restarts.

CoreEngine *engine_init(const char *wal_path);
void engine_shutdown(CoreEngine *db);
void engine_scan(CoreEngine *db, void *user_data, void (*cb)(const char *key, const RawValue *val, void *user_data));
void engine_search(CoreEngine *db, const char *q, const char *type, void *user_data, void (*cb)(const char *key, const RawValue *val, void *user_data));

bool engine_put(CoreEngine *db, const char *key, ValueType type, const void *data, size_t size);
RawValue *engine_get(CoreEngine *db, const char *key);
bool engine_exists(CoreEngine *db, const char *key);
bool engine_cas_put(CoreEngine *db, const char *key, ValueType type, const void *data, size_t size, uint64_t expected_version);
// Returns false when the key is absent OR when the delete could not be
// queued for WAL persistence (the in-memory delete still happened).
bool engine_delete(CoreEngine *db, const char *key);

// Internal helpers for WAL recovery (bypass logging)
bool engine_put_raw(CoreEngine *db, const char *key, ValueType type, const void *data, size_t size);
bool engine_put_raw_versioned(CoreEngine *db, const char *key, ValueType type, const void *data, size_t size, uint64_t version);

// Test/ops hook: verifies the secondary index is internally consistent.
bool engine_index_is_sorted(CoreEngine *db);

void engine_get_stats(CoreEngine *db, EngineStats *stats);

#endif

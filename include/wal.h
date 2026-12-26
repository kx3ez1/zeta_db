#ifndef WAL_H
#define WAL_H

#include "engine.h"
#include <stdbool.h>
#include <stddef.h>

void* wal_start_logger(CoreEngine *db, const char *path);
void wal_stop_logger(void *ctx);

// Appends a record to the WAL. Returns true if the record was accepted for
// persistence (or already fully synced in ZETA_WAL_SYNC_MODE=always), false
// if it was dropped (shutting down, oversized, or a write failure occurred).
// `version` is persisted so OCC versions survive restarts.
bool wal_append(void *ctx, const char *key, ValueType type, const void *data, size_t size, uint64_t version);

// Replays the log into the engine. Understands both the legacy 12-byte header
// format and the v2 format (magic "ZDB1" + CRC32 + version). The file is
// truncated back to the end of the last valid record (self-healing).
void wal_recover(CoreEngine *db, const char *path);

// Atomically rewrites the WAL as a compact snapshot of the engine's current
// in-memory state (write to <path>.checkpoint.tmp, fsync, rename). Call only
// while no other thread is appending (e.g. during graceful shutdown).
bool wal_checkpoint(CoreEngine *db, const char *path);

void wal_register_yield_callback(void (*cb)(void));

#endif

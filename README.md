# ZetaDB

ZetaDB is an ultra-fast **in-memory key-value database** designed for high performance, safety, and reliability. It stores data directly in RAM for rapid response times while using Write-Ahead Logging (WAL) to ensure your data is **crash-safe** and never lost if the server stops unexpectedly.

---

## Executive Summary

- **In-Memory Performance**: Engine operations execute directly in system RAM, achieving multi-million requests per second.
- **Crash-Safe Durability**: Sequential Write-Ahead Logging (WAL) with CRC32-validated, self-healing recovery; optional fully-synchronous (`fsync`-per-write) mode.
- **Fine-Grained Sharding**: 16 shards with per-shard spinlocks and dynamically growing hash tables, plus Optimistic Concurrency Control (OCC) for safe parallel read and write access.
- **Bounded Recovery**: WAL checkpointing on graceful shutdown compacts the log so restart time and disk usage stay bounded.
- **REST Interface**: Built-in coroutine HTTP server providing clean RESTful endpoints for integration.

---

## Key Features

- **In-Memory Core Engine**: High-speed key-value storage operations (`GET`, `PUT`, `DELETE`, `EXISTS`).
- **Crash-Safe Durability & WAL**: Automatic state recovery on system crashes or unexpected shutdowns. Records are CRC32-protected and torn tails are healed automatically; OCC versions persist across restarts.
- **WAL Checkpointing**: Graceful shutdown compacts the WAL into an atomic snapshot, keeping recovery time and disk usage bounded.
- **Configurable Durability**: Choose between buffered (`interval`) and fully synchronous (`always`) WAL sync modes.
- **Fast Existence Checks**: Specialized `engine_exists()` lookup that checks if a key exists up to **2x faster** without loading large data values into memory.
- **Concurrency & OCC**: Handles simultaneous traffic smoothly with sharded spinlocks and Optimistic Concurrency Control (CAS writes).
- **Optional Secondary Index**: Prefix/suffix/substring/wildcard queries via a sorted suffix index; disable it (`ZETA_SECONDARY_INDEX=0`) to maximize write throughput (queries fall back to scans).
- **RESTful HTTP API**: Standard HTTP server supporting text, numbers, JSON objects, bulk operations, and API Key authentication. See full [HTTP API Documentation](HTTP_API.md).

---

## HTTP API Reference

All endpoints return a unified JSON envelope:

```json
{ "status": "success", "code": "OK", "data": { }, "error": null }
```

Keys are limited to **255 characters**; values are limited to **16 MB**. Value types are auto-detected (`VAL_STRING`, `VAL_INT`, `VAL_JSON_BLOB`) or forced with `?type=int` / `?type=VAL_INT`.

### Service Discovery — `GET /`

Returns server metadata and the list of available endpoints.

```bash
curl http://localhost:8080/
```

### Read — `GET /<key>`

```bash
curl http://localhost:8080/my_key
```

```json
{ "status": "success", "code": "OK",
  "data": { "version": 105, "type": "VAL_STRING", "value": "Hello Database" },
  "error": null }
```

Missing keys return `404 KEY_NOT_FOUND`.

### Exists — `GET /exists/<key>`

Lightweight existence check that does not copy the value payload.

```bash
curl http://localhost:8080/exists/my_key
# → { "data": { "key": "my_key", "exists": true } }
```

### Write — `POST /<key>` or `PUT /<key>`

Creates or updates a key. `POST` and `PUT` are equivalent.

```bash
curl -X POST http://localhost:8080/my_key \
  -H "Content-Type: application/json" \
  -d '{"name": "ZetaDB", "status": "active"}'
```

**Query parameters:**

| Parameter | Meaning |
| :--- | :--- |
| `type` | `int`/`VAL_INT` only: parses the body as a signed 32-bit integer (JSON is auto-detected; other `type` values are ignored) |
| `expected_version` | **CAS write**: only applies if the key's current version equals this value. `expected_version=0` = create-only (fails if the key exists). Passing this parameter alone enables CAS mode |
| `version` | Deprecated alias for `expected_version` |
| `cas` | Optional boolean flag: `cas=true`/`cas=1` enables CAS (version defaults to 0), `cas=false`/`cas=0` disables it. Integer versions are **not** accepted here — use `expected_version` |

**CAS example** — write only if the key is still at version 104:

```bash
curl -X POST "http://localhost:8080/my_key?expected_version=104" \
  -H "Content-Type: application/json" -d '{"name": "ZetaDB"}'
```

On mismatch the server returns `412 VERSION_MISMATCH` with `current_version` and `requested_version` in the error details — re-read the key and retry with the fresh version.

Success response:

```json
{ "status": "success", "code": "OK",
  "data": { "version": 105, "requested_version": 104 },
  "error": null }
```

### Delete — `DELETE /<key>`

```bash
curl -X DELETE http://localhost:8080/my_key
```

`GET /<key>?delete=true` is also accepted for compatibility, but prefer `DELETE` — link prefetchers and crawlers may follow GET URLs.

### Bulk Operations

All three are `POST` endpoints taking a JSON body; per-item failures are reported inside `data.results` without failing the whole batch.

**`POST /bulk/get`** — fetch many keys:

```bash
curl -X POST http://localhost:8080/bulk/get \
  -H "Content-Type: application/json" \
  -d '{"keys": ["user_101", "user_102"]}'
```

**`POST /bulk/put`** — write many keys. Each item in `writes` accepts `key` (required, ≤255 chars), `value` (required), and optional `type` (`VAL_INT`/`int`, `VAL_JSON_BLOB`/`json`, `VAL_STRING`). Integers must fit in signed 32-bit range or the item fails with `INVALID_INTEGER`:

```bash
curl -X POST http://localhost:8080/bulk/put \
  -H "Content-Type: application/json" \
  -d '{"writes": [
        {"key": "user_101", "value": "Alice"},
        {"key": "user_103", "type": "VAL_INT", "value": 999},
        {"key": "user_104", "value": {"role": "admin"}}
      ]}'
```

**`POST /bulk/delete`** — delete many keys:

```bash
curl -X POST http://localhost:8080/bulk/delete \
  -H "Content-Type: application/json" \
  -d '{"keys": ["user_101", "user_102"]}'
```

### Query — `GET /query`

Search keys by substring (default), prefix, suffix, or wildcard:

```bash
curl "http://localhost:8080/query?q=user_&type=prefix&limit=10&offset=0"
curl "http://localhost:8080/query/user_?type=wildcard"   # filter may also be a path segment
```

| Parameter | Meaning |
| :--- | :--- |
| `q` / `filter` / path segment | Search string (URL-decoded, max 255 chars) |
| `type` | `substring` (default), `prefix`, `suffix`, `wildcard` (`fnmatch` syntax) |
| `limit` | Max results (default 10) |
| `offset` | Results to skip (default 0) |

### Stats — `GET /stats`

```json
{ "data": { "total_keys": 4200, "memory_bytes": 1048576, "cas_conflicts": 14 } }
```

### Metrics — `GET /metrics`

Prometheus text exposition (`zeta_db_gets_total`, `zeta_db_puts_total`, `zeta_db_keys_active`, per-shard key gauges, etc.).

### Authentication

Disabled by default. Set `ENABLE_AUTH=true` plus `API_KEY=<key>` (or let the server generate one — it's printed at boot) and send the key as `X-API-Key: <key>` or `Authorization: Bearer <key>` on every request.

### Common Error Codes

Structured errors return JSON; `BAD_REQUEST`, `METHOD_NOT_ALLOWED`, and `SERVICE_UNAVAILABLE` return plain text.

| HTTP | `code` / body | Meaning |
| :--- | :--- | :--- |
| 400 | `INVALID_JSON` | Body looks like JSON but failed to parse |
| 400 | `INVALID_INTEGER` | `type=int` body not a valid int32 |
| 400 | `KEY_TOO_LONG` | Key exceeds 255 characters |
| 400 | `Bad Request` (text) | Malformed bulk body, bad `cas`/`expected_version` param, unreadable body |
| 401 | `UNAUTHORIZED` | Missing/invalid API key when auth is enabled |
| 404 | `KEY_NOT_FOUND` | Read/delete of a missing key |
| 405 | `Method Not Allowed` (text) | Unsupported verb on an endpoint |
| 411 | `LENGTH_REQUIRED` | Write without `Content-Length` (chunked encoding unsupported) |
| 412 | `VERSION_MISMATCH` | CAS expected version didn't match |
| 413 | `VALUE_TOO_LARGE` | Body exceeds 16 MB |
| 500 | `INTERNAL_ERROR` | Engine/WAL failure |
| 503 | `Service Unavailable` (text) | Server at coroutine capacity |

Full details in [HTTP_API.md](HTTP_API.md) and [openapi.json](openapi.json).

---

## Configuration Reference

All configuration is done via environment variables (full table in the [HTTP API Documentation](HTTP_API.md)). The most important ones:

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `PORT` | `8080` | HTTP listen port |
| `WAL_FILE_PATH` | `storage_ledger.wal` | Write-Ahead Log location |
| `ZETA_WAL_SYNC_MODE` | `interval` | `interval` = fast buffered flush; `always` = fsync per write (fully durable) |
| `ZETA_CHECKPOINT_ON_SHUTDOWN` | `true` | Compact the WAL into a snapshot on graceful shutdown |
| `ZETA_SECONDARY_INDEX` | `1` | Set `0` to disable the query index (faster writes, queries fall back to scans) |
| `ENABLE_AUTH` / `API_KEY` | off / random | API key authentication |
| `IDLE_TIMEOUT_MS` / `MAX_CONNECTION_MS` | `30000` / `600000` | Slow-loris & dead-connection protection |

**Durability semantics**: in the default `interval` mode, an OS crash or power loss may lose up to ~1 second of acknowledged writes (process crashes lose nothing already flushed). Set `ZETA_WAL_SYNC_MODE=always` when no acknowledged write may ever be lost.

---

## Quick Start: Deployment with Docker

The easiest way to run ZetaDB without installing C/C++ build tools is using **Docker** or **Docker Compose**.

### Option 1: Docker Compose (Recommended)

Run one command to start the database server with automatic data saving:

```bash
# Start ZetaDB in the background
docker compose up -d

# View real-time server logs
docker compose logs -f

# Check server status
docker compose ps

# Stop the database server
docker compose down
```

### Option 2: Single Docker Command

```bash
# Build the Docker image
docker build -t zeta_db .

# Run the container (maps port 8080 and saves data to 'zeta_data' volume)
docker run -d \
  --name zeta_db_container \
  -p 8080:8080 \
  -e PORT=8080 \
  -v zeta_data:/app/data \
  zeta_db
```

---

## Building & Testing from Source (For Developers)

### Prerequisites
- GCC / Clang (C11 & C++14 support)
- CMake (>= 3.10)

### 1. Compile the Project
```bash
mkdir -p build && cd build
cmake ..
make -j$(nproc)
```

> Building for production or Docker? Add `-DBUILD_TESTING=OFF` to skip
> downloading Google Test entirely: `cmake -DBUILD_TESTING=OFF ..`

### 2. Run All Automated Tests
```bash
cd build
ctest --output-on-failure
```

#### Test Suites

| Test Suite | Status | Focus Area |
| :--- | :--- | :--- |
| `DBConcurrencyTest` | ✅ Passed | High-intensity writes & dirty read isolation |
| `ConcurrencyStressTests` | ✅ Passed | Writer starvation & deadlock resilience |
| `ACIDStressTest` | ✅ Passed | Lost updates & WAL synchronized recovery |
| `CrashSafetyTest` | ✅ Passed | Hard-kill reconstruction & corrupt WAL boundaries |
| `OCCTest` | ✅ Passed | Optimistic Concurrency Control overselling checks |
| `CRUDTest` | ✅ Passed | Base operations, tombstone semantics, version persistence across recovery, memory engine statistics |
| `HTTPAPITest` | ✅ Passed | REST API, pagination, metrics, JSON validation, PUT/DELETE verbs, chunked-transfer rejection, control-char escaping |
| `HTTPAuthTest` | ✅ Passed | API Key & Bearer token security enforcement |
| `HTTPOverflowTest` | ✅ Passed | Buffer overflow & payload boundary robustness |

---

## Complete API Documentation

For step-by-step instructions on connecting web apps, sending JSON requests, and setting up API Keys, read the full [HTTP API Documentation](HTTP_API.md). A machine-readable spec is available at [openapi.json](openapi.json).

---

## Acknowledgments & Third-Party Credits

- **[cJSON](https://github.com/DaveGamble/cJSON)**: Lightweight ANSI C JSON parser created by Dave Gamble and contributors, used for JSON payload parsing and serialization.

# ZetaDB HTTP API Documentation

ZetaDB exposes a coroutine-based HTTP interface for key-value operations, queries, and monitoring. All responses use a unified JSON envelope:

```json
{ "status": "success", "code": "OK", "data": { }, "error": null }
```

**Limits:** keys ≤ 255 characters, values ≤ 16 MB. Requests must send `Content-Length` (chunked transfer encoding is rejected with `411`). HTTP/1.1 keep-alive is the default.

**Value types** (reported as `"type"` in responses):

- `VAL_STRING` — plain text (default for non-JSON bodies)
- `VAL_INT` — signed 32-bit integer (auto-detected for bare numbers, or forced with `?type=int` / `?type=VAL_INT`)
- `VAL_JSON_BLOB` — JSON object/array (auto-detected when the body starts with `{` or `[`; cannot be forced via `type=` on single-key writes)

---

## 1. Configuration & Authentication

| Environment Variable | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `8080` | HTTP listen port |
| `ENABLE_AUTH` | `false` | Enable API key auth when `1`/`true`/`yes` |
| `API_KEY` | *(generated)* | Pre-shared key; if omitted a random 32-char hex key is generated and printed at boot |
| `WAL_FILE_PATH` | `storage_ledger.wal` | Write-Ahead Log path |
| `ZETA_WAL_SYNC_MODE` | `interval` | `interval`: background flush+fsync (~1s loss window on power loss). `always`: fsync before every ack (fully durable) |
| `ZETA_CHECKPOINT_ON_SHUTDOWN` | `true` | Compact WAL into a snapshot on graceful shutdown |
| `ZETA_SECONDARY_INDEX` | `1` | `0` disables the query index (faster writes; queries fall back to scans) |
| `IDLE_TIMEOUT_MS` | `30000` | Close idle connections (slow-loris protection) |
| `MAX_CONNECTION_MS` | `600000` | Hard cap on connection lifetime |
| `MAX_QUERY_BUF_SIZE` | `16777216` | Max size of a single query response buffer |

When auth is enabled, send the key as `X-API-Key: <key>` or `Authorization: Bearer <key>`; otherwise requests get `401 UNAUTHORIZED`.

---

## 2. Key-Value Operations

### Service discovery — `GET /`

Returns server metadata and the endpoint list.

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

Missing key → `404 KEY_NOT_FOUND`.

### Exists — `GET /exists/<key>`

Checks key presence without copying the value payload.

```bash
curl http://localhost:8080/exists/my_key
# → { "data": { "key": "my_key", "exists": true } }
```

### Write — `POST /<key>` or `PUT /<key>`

Creates or updates a key (`POST`/`PUT` equivalent). Body is the raw value; `Content-Type` is informational only.

```bash
curl -X POST http://localhost:8080/my_key \
  -H "Content-Type: application/json" \
  -d '{"name": "ZetaDB", "status": "active"}'
```

**Query parameters:**

| Parameter | Meaning |
| :--- | :--- |
| `type` | `int`/`VAL_INT` only: parse the body as a signed 32-bit integer (other values are ignored; JSON is auto-detected) |
| `expected_version` | **CAS write**: applies only if the key's current version equals this value; `0` = create-only. Passing it enables CAS mode |
| `version` | Deprecated alias for `expected_version` |
| `cas` | Boolean flag only: `true`/`1` enables CAS (version defaults to 0), `false`/`0`/`no`/`off` disables it. Integers are rejected — use `expected_version` |

**CAS example** — write only if the key is still at version 104:

```bash
curl -X POST "http://localhost:8080/my_key?expected_version=104" \
  -H "Content-Type: application/json" -d '{"name": "ZetaDB"}'
```

Success:

```json
{ "status": "success", "code": "OK",
  "data": { "version": 105, "requested_version": 104 },
  "error": null }
```

Mismatch → `412 VERSION_MISMATCH`:

```json
{ "status": "error", "code": "VERSION_MISMATCH", "data": null,
  "error": { "message": "The version requested (104) does not match the current database live state.",
             "details": { "current_version": 105, "requested_version": 104 } } }
```

Re-read the key and retry with the fresh version. A malformed `cas`/`expected_version` value returns `400`.

### Delete — `DELETE /<key>`

```bash
curl -X DELETE http://localhost:8080/my_key
```

`GET /<key>?delete=true` is accepted for compatibility, but prefer `DELETE` — crawlers and link prefetchers may follow GET URLs.

---

## 3. Bulk Operations

All are `POST` endpoints with a JSON body. Per-item failures appear in `data.results` without failing the batch.

### `POST /bulk/get`

```bash
curl -X POST http://localhost:8080/bulk/get \
  -H "Content-Type: application/json" \
  -d '{"keys": ["user_101", "user_102", "non_existent"]}'
```

Each result: `{key, status, version, type, value}` on success; `{key, status:"error", code:"KEY_NOT_FOUND", message}` on miss. Non-string entries in `keys` are skipped.

### `POST /bulk/put`

```bash
curl -X POST http://localhost:8080/bulk/put \
  -H "Content-Type: application/json" \
  -d '{"writes": [
        {"key": "user_101", "value": "Alice"},
        {"key": "user_103", "type": "VAL_INT", "value": 999},
        {"key": "user_104", "value": {"role": "admin"}}
      ]}'
```

Each `writes` item: `key` (required string, ≤255 chars → else `KEY_TOO_LONG`), `value` (required), `type` (optional: `VAL_INT`/`int`, `VAL_JSON_BLOB`/`json`, `VAL_STRING`; auto-detected when omitted — objects/arrays → `VAL_JSON_BLOB`, numbers → `VAL_INT`, else `VAL_STRING`). Integers must fit int32 → else `INVALID_INTEGER`. Items missing `key`/`value` are skipped.

### `POST /bulk/delete`

```bash
curl -X POST http://localhost:8080/bulk/delete \
  -H "Content-Type: application/json" \
  -d '{"keys": ["user_101", "user_102"]}'
```

Per-item results: `{key, status:"success"}` or `{key, status:"error", code:"KEY_NOT_FOUND", message}`.

---

## 4. Query — `GET /query`

Searches **keys** (not values) by substring, prefix, suffix, or wildcard.

```bash
curl "http://localhost:8080/query?q=user_&type=prefix&limit=10&offset=0"
curl "http://localhost:8080/query/user_?type=wildcard"   # filter may also be a path segment
```

| Parameter | Meaning |
| :--- | :--- |
| `q` / `filter` / path segment | Search string; URL-decoded (`%XX`, `+`→space), truncated to 255 chars |
| `type` | `substring` (default), `prefix`, `suffix`, `wildcard` (`fnmatch`: `*`, `?`, `[...]`) |
| `limit` | Max results (default 10) |
| `offset` | Results to skip (default 0) |

Response `data`: `{total, limit, offset, truncated, results: [{key, value}]}`. Values are always returned as JSON strings regardless of stored type.

---

## 5. Stats — `GET /stats`

```json
{ "status": "success", "code": "OK",
  "data": { "total_keys": 4200, "memory_bytes": 1048576, "cas_conflicts": 14 },
  "error": null }
```

## 6. Metrics — `GET /metrics`

Prometheus text exposition: `zeta_db_gets_total`, `zeta_db_get_misses_total`, `zeta_db_puts_total`, `zeta_db_deletes_total`, `zeta_db_cas_success_total`, `zeta_db_cas_conflict_total`, `zeta_db_keys_active`, `zeta_db_value_bytes`, and per-shard `zeta_db_shard_keys{shard="N"}` gauges.

---

## 7. Durability, WAL & Recovery

- **Write path**: every write is applied in memory and appended to a buffered WAL; a background thread flushes and `fdatasync`s at least once per second (or when the buffer fills).
- **Sync modes**: `interval` (default) may lose up to ~1s of acknowledged writes on power loss; `always` fsyncs before the response — no acknowledged write is ever lost.
- **Checkpoints**: graceful shutdown (SIGINT/SIGTERM) compacts the WAL into a snapshot of live keys + OCC versions, atomically renamed over the old log.
- **Self-healing recovery**: records are CRC32-validated on restart; a torn tail (hard kill mid-flush) is truncated back to the last intact record.
- **Versions survive restarts**: OCC versions are stored in every WAL record, so CAS clients keep their guarantees across restarts.
- **Legacy logs**: pre-v2 WAL files (12-byte headers, no magic) remain readable and are upgraded at the first checkpoint.

---

## 8. Error Codes

Structured errors return the JSON envelope; `BAD_REQUEST`, `METHOD_NOT_ALLOWED`, and `SERVICE_UNAVAILABLE` return plain text.

| HTTP | `code` / body | Trigger |
| :--- | :--- | :--- |
| 400 | `INVALID_JSON` | Body looks like JSON but failed to parse |
| 400 | `INVALID_INTEGER` | `type=int` body not a valid int32 |
| 400 | `KEY_TOO_LONG` | Key exceeds 255 characters |
| 400 | `Bad Request` (text) | Malformed bulk body, bad `cas`/`expected_version` param, unreadable body, non-GET on `/query` |
| 401 | `UNAUTHORIZED` | Missing/invalid API key when auth enabled |
| 404 | `KEY_NOT_FOUND` | Read/delete of a missing key |
| 405 | `Method Not Allowed` (text) | Unsupported verb on an endpoint |
| 411 | `LENGTH_REQUIRED` | Chunked transfer encoding (unsupported) |
| 412 | `VERSION_MISMATCH` | CAS expected version didn't match |
| 413 | `VALUE_TOO_LARGE` | Body exceeds 16 MB |
| 500 | `INTERNAL_ERROR` | Engine/WAL failure, OOM |
| 503 | `Service Unavailable` (text) | Server at coroutine capacity |

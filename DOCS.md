# LiteServe — Technical Documentation

This is the detailed reference for LiteServe. For a short overview, see [README.md](README.md).

> ⚠️ **Starting limitation — no TLS.** LiteServe v1 speaks **plain HTTP only**. There is no built-in HTTPS listener and no certificate management. This is safe **only** when something in front terminates TLS (e.g. Railway's edge presents an HTTPS endpoint and forwards HTTP internally) or on a private network/VPN. Exposed directly on the public internet over HTTP, auth tokens and all SQL/data travel in plaintext. Native TLS is planned later work, not a v1 feature.

## Contents

- [Architecture](#architecture)
- [HTTP API](#http-api)
- [Transactions model](#transactions-model)
- [Authentication](#authentication)
- [Configuration](#configuration)
- [Backups & restore](#backups--restore)
- [Go client](#go-client)
- [Deployment](#deployment)
- [Limitations & tradeoffs](#limitations--tradeoffs)
- [Development](#development)
- [Roadmap](#roadmap-not-in-v1)

## Architecture

LiteServe is a single Go binary wrapping one SQLite database file:

```
clients ──HTTP/JSON──▶ LiteServe ──▶ SQLite file (WAL)
                          │
                          └──hourly──▶ S3-compatible storage (snapshots)
```

Design points:

- **One database per process.** Deploy one process per database; the data path is a single SQLite file (plus `-wal`/`-shm` sidecars in WAL mode).
- **Pure Go, no CGo.** SQLite comes from [`modernc.org/sqlite`](https://modernc.org/sqlite), the project's one agreed third-party dependency (plus its transitive deps). `CGO_ENABLED=0` produces a static binary that runs anywhere — scratch Docker image, systemd, a laptop.
- **Everything else is stdlib.** HTTP server (`net/http`), S3 SigV4 client (hand-rolled over `crypto/hmac` + HTTP), gzip, `log/slog` JSON logging. No AWS SDK.
- **Separate read/write pools.** A small read pool serves queries concurrently (WAL allows readers alongside the writer); a dedicated single-connection write pool serialises all writes. Batches run under `BEGIN IMMEDIATE` on that connection, so atomicity is enforced by construction, not just by SQLite locking.
- **Per-connection pragmas.** `journal_mode=WAL` (verified at startup), `busy_timeout=5000`, `foreign_keys=ON`, and `synchronous` from config (`NORMAL` default; `FULL`/`EXTRA` allowed; `OFF` refused — see [Limitations](#limitations--tradeoffs)).
- **No HA, by design.** No Raft, no replication, no clustering — killing rqlite-class complexity is an explicit goal. Single point of failure is accepted; backups are the recovery story.

### Why not libSQL / rqlite?

libSQL offers replication and embedded replicas; rqlite offers Raft-backed HA. Both solve problems LiteServe explicitly does not have (multi-node durability/availability). LiteServe trades those away for operational simplicity: one file, one process, stateless HTTP, hourly S3 snapshots.

## HTTP API

All endpoints are JSON. SQL endpoints and admin endpoints require `Authorization: Bearer <token>`. `/healthz` and `/readyz` are unauthenticated for platform probes.

### Data endpoints

`POST /v1/query` — read statement:

```json
// request
{"sql": "SELECT id, body FROM notes WHERE id > ?", "params": [0]}
// response
{"columns": ["id", "body"], "rows": [[1, "hello"]], "truncated": false}
```

- `params` may be an **array** (positional `?`) or an **object** (named parameters, e.g. `{"sql": "SELECT :n", "params": {"n": "x"}}`).
- Rows are arrays in column order (duplicate column names survive). Results are capped at `max-rows` (default 10,000 rows) and `max-response-bytes` (default 16 MiB of JSON-encoded rows); overflow of either sets `truncated: true` rather than erroring.
- Blobs are returned as `{"$blob": "<base64>"}`. Integers come back as JSON numbers; `NULL` as `null`.

`POST /v1/execute` — single write statement:

```json
// request
{"sql": "INSERT INTO notes(body) VALUES(?)", "params": ["hello"]}
// response
{"rows_affected": 1, "last_insert_id": 1}
```

`POST /v1/batch` — atomic multi-statement unit:

```json
// request
{"statements": [
  {"sql": "INSERT INTO orders(...) VALUES(...)"},
  {"sql": "UPDATE stock SET qty = qty - 1 WHERE sku = ?", "params": ["A1"]}
]}
// response
{"results": [{"rows_affected": 1, "last_insert_id": 5}, {"rows_affected": 1, "last_insert_id": 0}]}
```

All statements commit or none do. On failure the error includes `statement_index` identifying the offending statement. Batches are capped at 1,000 statements.

**Statement rules** (enforced server-side, `400 invalid_sql` on violation): each request element must be exactly one statement (use `/v1/batch` for several); `/v1/query` accepts only read statements (`SELECT`/`VALUES`/`EXPLAIN`, read-only `WITH … SELECT`, bare read `PRAGMA`s) and its pool runs with `PRAGMA query_only(1)`; `/v1/execute` and `/v1/batch` reject transaction-control statements (`BEGIN`/`COMMIT`/`END`/`ROLLBACK`/`SAVEPOINT`/`RELEASE`), `VACUUM`, `ATTACH`/`DETACH`, and setter forms of invariant pragmas (`synchronous`, `journal_mode`, `foreign_keys`, `query_only`, `locking_mode`, `writable_schema`) — the server manages transactions and these connection settings. A `CREATE TRIGGER … BEGIN …; END` body counts as one statement. `last_insert_id` is reported only for statements that actually insert (`INSERT`/`REPLACE`); it is `0` otherwise.

**Parameter values** supported in requests: `null`, booleans, numbers, strings, and blobs as `{"$blob": "base64..."}`. JSON numbers that are integral bind as integers; others as floats.

### Admin endpoints

| Endpoint | Description |
|---|---|
| `POST /admin/backup` | Trigger an S3 snapshot now (token required). Returns `{"object": "<key>"}`. `409` if a backup is already running; `503` if S3 isn't configured. |
| `GET /admin/status` | `database` path, `synchronous` mode, and backup status (`enabled`, `last_backup_at`, `last_backup_object`, `last_backup_error`). |

### Health endpoints

| Endpoint | Description |
|---|---|
| `GET /healthz` | Liveness: `{"status": "ok"}`. |
| `GET /readyz` | Readiness: pings the read pool only (so a long write batch doesn't fail readiness); `503` if the database is unreachable. |

### Errors

Failures return a structured envelope:

```json
{"error": {
  "code": "constraint_violation",
  "message": "UNIQUE constraint failed: ...",
  "sqlite_code": 2067,
  "retryable": false,
  "statement_index": 1
}}
```

| Code | HTTP | Meaning |
|---|---|---|
| `unauthorized` | 401 | Missing/invalid token |
| `invalid_json` | 400 | Malformed request body |
| `invalid_params` | 400 | Bad parameter encoding |
| `invalid_batch` | 400 | Empty/oversized batch |
| `invalid_sql` | 400 | Empty statement, multiple statements in one element, or a statement type not allowed on that endpoint |
| `timeout` | 504 | Operation exceeded `query-timeout` — **`retryable: true`** |
| `sql_error` | 400 | SQLite error (`SQLITE_ERROR` class: syntax, no such table, …) |
| `constraint_violation` | 409 | Integrity constraint (`SQLITE_CONSTRAINT` class) |
| `read_only` | 403 | Attempted write to a read-only database |
| `locked` | 503 | `SQLITE_BUSY`/`SQLITE_LOCKED` — **`retryable: true`** |
| `database_corrupt` | 500 | `SQLITE_CORRUPT`/`SQLITE_NOTADB` |
| `disk_full` | 507 | `SQLITE_FULL` |
| `rate_limited` | 429 | Rate limiter tripped |
| `body_too_large` | 413 | Body exceeds `max-body-bytes` |
| `backup_disabled` | 503 | `POST /admin/backup` with no S3 configured |
| `backup_in_progress` | 409 | A backup is already running |
| `backup_failed` | 500 | Backup attempt failed (see `/admin/status`) |
| `not_ready` | 503 | `/readyz` database ping failed |
| `internal_error` | 500 | Unexpected failure |

### Limits & guardrails

Configurable defaults: max body 1 MiB, max response 16 MiB, per-operation timeout 30 s, max rows per query 10,000, batch max 1,000 statements, optional global rate limit (`rate-limit-per-sec`, off by default). Every response carries an `X-Request-ID`, `Cache-Control: no-store`, and `X-Content-Type-Options: nosniff`; logs are JSON `slog` with request IDs, method, path, status, and duration — SQL parameters and tokens are **never** logged (nor printed in flag help).

## Transactions model

LiteServe has **no long-lived, server-side transactions and no sessions**:

- A single query/execute is auto-committed.
- A **batch** request runs inside one server-side transaction (`BEGIN IMMEDIATE` … `COMMIT`, rollback on any failure) — all-or-nothing. This covers most real transactional needs: order + stock + audit row submitted as one atomic unit, and migration scripts.
- You **cannot** `BEGIN`, make several HTTP requests with application logic in between, then `COMMIT`. That would require stateful sessions with timeouts and cleanup, and is out of scope. The server enforces this by rejecting transaction-control statements outright (`400 invalid_sql`), so a stray `BEGIN`/`COMMIT` in a migration script fails loudly instead of silently committing half a batch or leaving the single write connection inside an open transaction.

### Migrations

Your app runs its own migrations as ordinary SQL through `execute` or `batch`. SQLite DDL is transactional (ordinary DDL — `VACUUM` and similar statements are excluded), so a migration sent as one batch is all-or-nothing. Coordination is the app's problem: if several replicas boot at once and each runs migrations, the server serialises the DDL but cannot know which replica owns migration duty — apps should treat "already applied" as success. An advisory-lock endpoint is a possible later nicety, not v1.

### Buffered client transactions

The Go client's `Transact` buffers `Exec` calls in memory and flushes them as one atomic batch when the callback returns nil. Nothing is sent before commit, so:

- If the callback returns an error, nothing reaches the server.
- Reads inside a buffered transaction would not see the buffered writes — therefore `Tx.Query` returns an explicit error rather than silently faking it. Query outside `Transact` instead.

## Authentication

- **Single static bearer token** (`LITESERVE_TOKEN`, required at startup — the server refuses to start without one). Compared in constant time (`crypto/subtle`).
- The same token covers data and admin endpoints. This is acceptable in v1 because a data token already implies full SQL access (`DROP TABLE` included), so a separate admin token would add little.
- All SQL/admin routes already pass through one auth middleware, so introducing named per-app tokens later means replacing that one comparison with a token→principal lookup, not restructuring the handlers.
- **The token is the security boundary.** Treat it like a database password: a leaked token is a compromised database. Parameter binding protects query construction; it does not limit a token holder. Read-only tokens (via `PRAGMA query_only` on a segregated pool) are a cheap phase-2 candidate.

## Configuration

Settings come from `LITESERVE_*` environment variables and can be overridden with flags (`serve -h` lists all flags). Flags win.

| Env var / flag | Default | Description |
|---|---|---|
| `LITESERVE_TOKEN` / `--token` | *(required)* | Bearer token for all SQL/admin endpoints. Prefer the env var: flag values are visible in the process list (neither is ever printed in `-h` help) |
| `LITESERVE_ADDR` / `--addr` | `$PORT`, else `:8080` | Listen address. Railway sets `$PORT`; the flag takes precedence |
| `LITESERVE_DATA_PATH` / `--data-path` | `liteserve.db` | SQLite database file path (parent dirs are created) |
| `LITESERVE_SYNCHRONOUS` / `--synchronous` | `NORMAL` | `NORMAL`, `FULL`, or `EXTRA` (`OFF` is refused — corruption risk on power loss). `NORMAL` pairs with WAL: fast, with a small theoretical loss window on OS crash/power failure. `FULL` fsyncs every commit |
| `LITESERVE_MAX_BODY_BYTES` / `--max-body-bytes` | `1048576` (1 MiB) | Maximum request body size |
| `LITESERVE_MAX_RESPONSE_BYTES` / `--max-response-bytes` | `16777216` (16 MiB) | Maximum JSON-encoded rows returned by one query (overflow → `truncated`) |
| `LITESERVE_QUERY_TIMEOUT` / `--query-timeout` | `30s` | Maximum duration of one SQL operation |
| `LITESERVE_MAX_ROWS` / `--max-rows` | `10000` | Maximum rows returned by one query (overflow → `truncated`) |
| `LITESERVE_RATE_LIMIT_PER_SEC` / `--rate-limit-per-sec` | `0` (off) | Global request rate limit, token bucket |
| `LITESERVE_BACKUP_INTERVAL` / `--backup-interval` | `1h` | Scheduled S3 backup interval (`0` disables the timer; manual backups still work). When enabled, a backup also runs immediately at startup |
| `LITESERVE_S3_BUCKET` / `--s3-bucket` | *(unset)* | Bucket storing snapshots. Unset disables backups entirely |
| `LITESERVE_S3_PREFIX` / `--s3-prefix` | `backups` | Key prefix for snapshots |
| `LITESERVE_S3_ENDPOINT` / `--s3-endpoint` | AWS default | Custom S3 endpoint URL, e.g. MinIO (`https://minio:9000`) |
| `LITESERVE_S3_REGION` / `--s3-region` | `us-east-1` | Region used for SigV4 signing |
| `LITESERVE_S3_ACCESS_KEY_ID` / `--s3-access-key-id` | falls back to `AWS_ACCESS_KEY_ID` | S3 credentials |
| `LITESERVE_S3_SECRET_ACCESS_KEY` / `--s3-secret-access-key` | falls back to `AWS_SECRET_ACCESS_KEY` | S3 credentials |
| `LITESERVE_S3_FORCE_PATH_STYLE` / `--s3-force-path-style` | `false` | Path-style URLs (`endpoint/bucket/key`) instead of virtual-host style (`bucket.endpoint/key`) — needed for most MinIO setups |

Configurable `synchronous` is a per-connection `PRAGMA` applied when each pooled connection opens — it has no other structural impact on the server.

## Backups & restore

### How a backup works

1. `VACUUM INTO` a temporary file on the same filesystem as the database. This produces a consistent snapshot of a live WAL database **without copying `.db`/`.db-wal` files out from under SQLite** (the classic corruption trap — never do that).
2. `PRAGMA integrity_check` the snapshot before uploading, so corruption is caught at backup time rather than during a restore.
3. Gzip the snapshot, computing SHA-256 of both the raw database and the compressed stream.
4. Upload to S3: key `prefix/YYYY/MM/DD/HHmmss-<unixnano>.db.gz`, with the raw SHA-256 stored as object metadata (`x-amz-meta-sha256`). Transient upload failures are retried (3 attempts; seekable bodies are rewound).

Triggers: immediately at startup and then hourly (when scheduled backups are enabled), `POST /admin/backup`, `liteserve backup`, and a final snapshot on graceful shutdown (SIGTERM/SIGINT; the shutdown backup waits for any in-flight backup instead of being skipped, and a failed shutdown backup exits non-zero). Only one backup runs at a time; concurrent manual attempts get `409`, scheduled attempts are skipped. Temp files need free space roughly equal to the DB size (snapshot) plus its compressed copy during backup; stale temp files from killed processes are swept at startup once older than 24h. Uploads are single-part `PUT`s (no multipart — see Limitations). `/admin/status` is seeded at startup from the newest existing bucket object, so it is meaningful before this process's first backup.

### S3 client

Hand-rolled SigV4 signing over stdlib HTTP — PUT/GET/LIST (with pagination; `Latest` streams one page at a time), virtual-hosted or path-style addressing, custom endpoints for MinIO/R2/Wasabi-style stores. Transient failures (network errors, HTTP 429/5xx) are retried up to 3 attempts with backoff; requests carry a 30s response-header timeout. No AWS SDK dependency. Errors from S3 (HTTP status + parsed `Code`/`Message`) propagate into logs and `/admin/status` (`last_backup_error`); backup failures never take the server down.

### Retention

**Keep indefinitely.** The server never prunes backups — storage and object count grow forever (~8,760 objects/year hourly). Use S3 lifecycle rules on the bucket if cost ever matters.

### Restore

Restore is by command only — the server must be stopped first:

```sh
liteserve restore --latest                       # most recent snapshot
liteserve restore --object backups/2026/01/02/030000-123.db.gz
liteserve restore --latest --force               # overwrite an existing DB
```

Safety behaviour (deliberate):

- **Refuses to overwrite** an existing database (or its `-wal`/`-shm`/`-journal`) unless `--force` is passed.
- Downloads, decompresses to a temp file on the target filesystem (fsynced before use), verifies the SHA-256 from object metadata when present, runs `PRAGMA integrity_check`, stages any existing `-wal`/`-shm`/`-journal` sidecars aside, then **atomically renames** into place and deletes the staged sidecars (a restored clean snapshot must not inherit the old WAL). If the rename fails, staged sidecars are restored, leaving the previous database untouched.
- `serve` starting with a missing database creates a fresh empty one — there is **no silent auto-restore on boot**.

Restore is downtime: download + decompress + verify time scales with snapshot size.

## Go client

`pkg` (package `liteserve`) in this repo — a thin stdlib HTTP client speaking the same protocol as any other client:

```go
client := liteserve.New("http://localhost:8080", token)

res, err := client.Query(ctx, "SELECT id, body FROM notes WHERE id > ?", 0)
// res.Columns []string, res.Rows [][]any (blobs decoded to []byte,
// integral JSON numbers to int64, others to float64), res.Truncated bool

er, err := client.Exec(ctx, "INSERT INTO notes(body) VALUES(?)", "hello")
// er.RowsAffected, er.LastInsertID

results, err := client.Batch(ctx, []liteserve.Statement{
    {SQL: "INSERT INTO notes(body) VALUES(?)", Params: []any{"a"}},
    {SQL: "INSERT INTO notes(body) VALUES(?)", Params: []any{"b"}},
})

_, err = client.Transact(ctx, func(tx *liteserve.Tx) error {
    tx.Exec("INSERT INTO notes(body) VALUES(?)", "buffered")
    return nil // flushes as one atomic batch; error ⇒ nothing sent
})

err = client.Ping(ctx) // GET /healthz
err = client.Ready(ctx) // GET /readyz

st, err := client.Status(ctx) // GET /admin/status (database, synchronous, backup)
key, err := client.Backup(ctx) // POST /admin/backup -> object key
```

`Query` automatically retries retryable errors (`locked`, `timeout`, …) up to 3 attempts with backoff, since reads are idempotent. Unsigned integers above int64 and non-finite floats are rejected client-side instead of silently losing precision or failing JSON encoding.

Parameters may also be named: `liteserve.Named{Name: "n", Value: "alice"}` (or `sql.NamedArg`) for `:n`/`@n`/`$n` placeholders — all parameters in one statement must use the same style.

Server failures surface as `*liteserve.Error` with `StatusCode`, `Code`, `SQLiteCode`, `Retryable`, and `StatementIndex` (batch failures).

A `database/sql` driver (`sql.Open("liteserve", ...)`) is **phase 2**, after the protocol is proven: it would buffer `Exec` inside a transaction and flush as a batch on Commit, and error explicitly on `Query` inside such a transaction. A Node client was considered and dropped from scope for now — the HTTP/JSON contract is language-agnostic, so it can be added later without server changes (noting the int64 > 2^53 caveat such a client would inherit).

## Deployment

### Anywhere (binary)

```sh
CGO_ENABLED=0 go build -trimpath -o liteserve .
```

The static binary runs directly, under systemd, in a container, or on a VPS. (On a bare VPS over the public internet, plain HTTP is unsafe — put it behind a TLS-terminating proxy or VPN; see the TLS warning at the top.)

### Docker

The included `Dockerfile` builds a static binary into a `scratch` image with a healthcheck:

```sh
docker build -t liteserve .
docker run -d -p 8080:8080 \
  -e LITESERVE_TOKEN=change-me \
  -v liteserve-data:/data \
  -e LITESERVE_DATA_PATH=/data/liteserve.db \
  liteserve
```

Scratch has no shell/curl, so the healthcheck uses the built-in subcommand: `liteserve healthcheck`. State lives in the data file + `-wal`/`-shm`; mount a persistent volume at the data path or the volume's directory.

### Railway

- Deploy the Dockerfile (or the binary) as a service.
- Set `LITESERVE_TOKEN` (and S3 env vars if backing up).
- **Mount a persistent volume** at the data path — otherwise redeploys wipe the local DB and you're restoring from S3 each time.
- Railway sets `$PORT`; LiteServe listens on it automatically. Point the public domain at the app port — HTTPS is terminated at Railway's edge, which covers LiteServe's HTTP-only limitation.
- Healthcheck path: `/healthz`.

## Limitations & tradeoffs

### Limitations

1. **No TLS in v1.** HTTP only. Safe behind a TLS-terminating platform (Railway edge, reverse proxy) or a private network/VPN; otherwise tokens and data are exposed in plaintext. Native TLS and/or ACME are future work.
2. **No high availability.** One process, one file, one machine. If it's down, the database is down; recovery is a manual restore from S3 (restore time grows with DB size).
3. **Single-writer ceiling.** SQLite serialises writes regardless of implementation. Many apps sharing one DB contend for the one writer; a long write batch (migration, bulk import) blocks other writers while readers continue under WAL. `SQLITE_BUSY` under contention is surfaced as a retryable `503 locked` — clients should retry with backoff.
4. **Single-token trust model.** Whoever holds the token has full SQL access, including `DROP TABLE`. No sandbox, no per-app isolation, no audit identity, no read-only token, and rotating the token disconnects the (single) client. Parameter binding protects query construction; it does not limit a token holder.
5. **No interactive transactions.** Workflows that must branch on intermediate results before committing cannot hold a transaction open across requests; restructure them as a single batch (or defer to a possible future session feature).
6. **App-coordinated migrations.** The server serialises DDL but cannot know which app replica owns migration duty. If several replicas boot simultaneously and all run migrations, only one wins — apps should treat "already applied" as success. No server-side advisory lock in v1.
7. **Backup limits.** Hourly RPO (~1 hour maximum data loss; more if backups fail — failures are logged and shown in `/admin/status`, serving continues). No point-in-time recovery or WAL archiving (a Litestream-style continuous shipper is possible later work). Backups need temp disk ≈ DB size. Indefinite retention means unbounded storage growth.
8. **`synchronous=OFF` is not offered** (power-loss corruption risk). `NORMAL` (default) accepts a small theoretical loss window on OS crash/power failure in exchange for speed; `FULL`/`EXTRA` trade throughput for durability.
9. **Client scope.** Go simple client in v1. The `database/sql` driver and any Node client are explicitly later. Int64 values travel as JSON numbers — exact in Go; a future Node client inherits the 2^53 safe-integer caveat.
10. **Restore is downtime.** Restoring requires stopping the server.
11. **No metrics endpoint in v1** beyond logs and `/admin/status`.
12. **No multipart upload.** Snapshots are uploaded with a single S3 `PUT`. Very large databases may hit request-size limits or timeouts on slow links; multipart/resumable upload is future work.

### Tradeoffs

| Decision | Why | Cost accepted |
|---|---|---|
| No HA / Raft / replication | Consensus is most of rqlite-class complexity; single-node was an explicit goal | Single point of failure; downtime = restore time |
| `modernc.org/sqlite` | Only credible no-CGo SQLite for Go | Slower compiles, larger binary, runtime throughput below the C build; one large third-party dependency tree |
| HTTP only, no TLS in v1 | The platform (Railway) terminates TLS; keeps v1 small | Plaintext anywhere a platform/proxy isn't doing TLS |
| Stateless batch transactions | No session state to store, expire, or leak; fits HTTP and simple clients | No interactive BEGIN…COMMIT across requests; no read-your-writes inside a buffered client transaction |
| Single token | One app connects; simplest config and client | No per-app revocation or audit identity yet (one shared auth middleware keeps this a localized change later) |
| Hourly `VACUUM INTO` snapshots | Consistent online snapshots without WAL-file copying tricks; no backup-API dependency | Up to ~1 h data loss (RPO); temp disk ≈ DB size during backup; IO spike on large DBs |
| Indefinite retention | Zero pruning logic; any historical snapshot restorable | Storage grows forever (8,760 objects/year); lifecycle rules are the operator's job |
| Restore by command only | No boot-time surprise replacing a good DB with a stale backup | Recovery is a manual operational step with server downtime |
| Simple Go client before `database/sql` driver | Proves the protocol with the least machinery | Existing `sql.DB` code doesn't work against it until phase 2 |
| Separate read/write pools | WAL readers don't block behind the single writer; writes serialised cleanly | More moving parts than one shared pool; `SQLITE_BUSY` still possible under load (surfaced as retryable) |
| Hand-rolled S3 client | No AWS SDK dependency; works against any S3-compatible store | SigV4/path-style edge cases are ours to own (covered by signature test vectors + fake-S3 round-trip tests) |

## Development

```sh
go test ./...          # unit + integration tests
go vet ./...
CGO_ENABLED=0 go build -trimpath -o liteserve .
```

Tests cover: WAL mode + CRUD, batch atomicity/rollback (including `statement_index` and rejection of transaction-control statements), statement validation (read-only query pool, single-statement rule, trigger bodies), `last_insert_id` semantics, response byte caps, HTTP auth and error classification (including timeouts), client round-trip incl. blobs and admin methods, backup→wipe→restore against a fake S3 server (including checksum mismatch and failed-restore sidecar preservation), S3 retry behaviour, and a SigV4 signature checked against an independently computed vector.

Project layout:

```
main.go               entrypoint (thin, package main)
pkg/client.go         Go client library (package liteserve)
internal/app/         command dispatch (serve, backup, restore, healthcheck) + lifecycle
internal/config/      env vars + flags
internal/store/       SQLite access (read/write pools, batches, snapshots)
internal/httpapi/     HTTP/JSON API, auth, limits, error mapping
internal/backup/      S3 client (SigV4) + backup/restore manager
```

## Roadmap (not in v1)

- `database/sql` driver in `pkg` (`sql.Open("liteserve", ...)`)
- Native TLS listener (bring-your-own certificates), optionally ACME
- Named/scoped tokens, including read-only tokens
- Backup retention policies; WAL archiving for point-in-time recovery
- Node.js client (the HTTP contract is language-agnostic)
- Advisory-lock endpoint for migration coordination
- Metrics endpoint

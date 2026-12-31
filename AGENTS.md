# AGENTS.md

LiteServe: single-node SQLite served over HTTP/JSON from one static Go binary;
`VACUUM INTO` snapshots to S3-compatible storage (immediately at startup when
scheduled backups are enabled, then hourly by default). Full reference:
`DOCS.md`.

Product goals, non-goals, priorities, and roadmap candidates live in
`GOALS.md` — read it before planning non-trivial changes, and flag conflicts
with a stated non-goal instead of silently overriding it.

## Commands
- All tests: `go test ./...`
- Single test: `go test ./internal/store/ -run TestBatchAtomicRollback -v`
- Vet: `go vet ./...`
- Build: `CGO_ENABLED=0 go build -trimpath -o liteserve .`
- Run: `LITESERVE_TOKEN=change-me ./liteserve serve --addr :8080 --data-path ./data.db`
  (`serve` is also the default with no subcommand / flags only)
- Docker: `docker build -t liteserve .` (scratch image; `ENTRYPOINT serve`,
  healthcheck via the built-in `liteserve healthcheck` subcommand — no shell/curl)
- No Makefile, CI, linter, or formatter config in this repo; don't invent targets.

## Layout
- `main.go` — thin; `os.Exit(app.Run(args, stdout, stderr))` (exit 0 ok / 1 runtime / 2 usage+config)
- `internal/app` — commands `serve|backup|restore|healthcheck`, lifecycle, shutdown backup
- `internal/config` — env vars, then flags seeded from env (flags win); `Validate`, `ResolvedAddr`
- `internal/store` — SQLite pools, statement policy (`validate.go`),
  `Query/Exec/Batch/Snapshot`, `IntegrityCheck`
- `internal/httpapi` — HTTP API, auth, param conversion, SQLite→HTTP error mapping
- `internal/backup` — hand-rolled SigV4 S3 client (`s3.go`) + backup/restore manager (`manager.go`)
- `internal/client` — internal HTTP client (param normalization, `Query` retries
  retryable errors, structured `Error`, admin `Ready`/`Status`/`Backup`); not a
  public API, covered via `internal/httpapi` tests
- `pkg/driver.go` — the public Go API: `database/sql` driver (package clause
  `driver`, import path ends `/pkg`) registered as `"liteserve"` on import
  (blank import or `sql.OpenDB(driver.NewConnector(...))`), built on
  `internal/client`; user apps never see the custom client

## Invariants / gotchas
- Only direct dep is `modernc.org/sqlite`; everything else stdlib. No AWS SDK,
  no CGo — keep `CGO_ENABLED=0` static builds working.
- HTTP only, no TLS listener by design; assume a TLS-terminating platform/proxy
  in front. Single bearer token (`LITESERVE_TOKEN`, constant-time compare) covers
  SQL + admin; `/healthz`/`/readyz` are unauthenticated. Never log the token,
  S3 secret, or SQL params (JSON `slog` to stdout + the daily log file;
  access-log fields are fixed). Logging (`internal/logging`): `serve` always
  mirrors logs to `<dir(data-path)>/logs/liteserve-YYYY-MM-DD.log` (UTC day,
  lazy rollover on write, 0600). Delivery is **async**: `NewAsync` runs one
  worker goroutine per sink (file/stdout) behind bounded queues (bulk 4096,
  priority 512); producers never block on sink I/O except Warn+ waiting
  ≤100ms for priority space. Info drops first when a queue fills; drops and
  write errors are counted (`Async.Stats()`) and reported via synthetic
  worker warnings. Envelope records carry their record-time day so backlogs
  drain into the right day's file (`Rotator.WriteDay`). `Close()` drops
  intake with an RWMutex gate (producers after close are no-ops), drains
  both workers with a 10s bound, then closes the rotator; `runServe` defers
  it first so it runs last. The second-signal path bypasses the queue
  (plain stderr line + `os.Exit`). An unwritable log dir at construction is
  a fatal config error (exit 2, before DB open).
  `backup`/`restore`/`healthcheck` keep plain `fmt` output and never create
  log files. Closed days are gzip-uploaded to the separate `logs/` S3 prefix
  (`backup.UploadLogFile`, never the `backups/` prefix restore scans) at
  rotation and by an async startup sweep for missed days; success is recorded
  with a `<file>.uploaded` marker sidecar, failures only warn. Local retention
  (`--log-retention-days`/`LITESERVE_LOG_RETENTION_DAYS`, default 30, 0 =
  forever): `logging.Prune` deletes files older than the window incl. today
  **regardless of upload state** (never-uploaded deletions are warned),
  run after the startup sweep and after each rotation-upload attempt by the
  always-running maintenance goroutine (`runLogMaintenance`).
- Config quirks: `Load` auto-loads `./.env` (cwd only, `envfile.go`) filling
  only unset keys — real env wins, malformed line is a config error, never
  log values. Addr precedence explicit > `$PORT` > `:8080`; undocumented
  fallbacks `DATABASE_PATH` and `STORAGE_ACCESS_KEY`/`STORAGE_SECRET_ACCESS_KEY`;
  token required for `serve` only (backup/restore don't need it, but do need
  S3 bucket + credentials); `serve` itself tolerates missing/partial S3 —
  warns "s3 backups not available" and runs with backups disabled, while
  backup/restore stay strict (`Validate` takes `requireS3`);
  `synchronous` must be NORMAL/FULL/EXTRA — OFF is
  refused in both `config.Validate` and `store.Open`, and runtime setter
  `PRAGMA`s for it (plus `journal_mode`, `foreign_keys`, `query_only`,
  `locking_mode`, `writable_schema`) are rejected by statement validation.
  Credential flags (`--token`, `--s3-access-key`, `--s3-secret-access-key`)
  register with empty defaults and restore the env value afterwards, so
  `-h` never prints live secrets — don't "simplify" back to seeded defaults.
  Flags are still visible in the process list; prefer env vars for secrets.
- DB access: separate read (8 conns) and write (1 conn) pools from one DSN
  builder, but the read DSN adds `query_only(1)` so the read pool can never
  mutate. Remaining pragmas are per-connection via DSN `_pragma` (WAL verified
  at open, `busy_timeout=5000`, `foreign_keys(1)`) — don't swap for a one-off
  `PRAGMA`. `/readyz` pings the read pool only (`ReadyRead`), so a long batch
  holding the write connection doesn't fail readiness.
- No sessions/interactive transactions: atomicity is one `Batch` on the single
  write connection (`BEGIN IMMEDIATE`, rollback on a background context,
  `BatchError` → `statement_index`, max 1000). Client `Transact` is buffered;
  `Tx.Query` errors by design. Statement policy (`internal/store/validate.go`,
  `ValidationError` → `400 invalid_sql`): exactly one statement per request
  element (`CREATE TRIGGER` bodies exempt — internal semicolons allowed);
  `/v1/query` accepts read verbs (`SELECT`/`VALUES`/`EXPLAIN`/`WITH…SELECT`/
  bare read `PRAGMA`) plus writes with a depth-0 `RETURNING` clause
  (`isReturningWrite`, executed on the write pool; plain writes still 400);
  query responses carry `column_types` (declared types, `""` for expressions);
  execute/batch reject `BEGIN`/`COMMIT`/`END`/`ROLLBACK`/
  `SAVEPOINT`/`RELEASE`/`VACUUM`/`ATTACH`/`DETACH` as the first verb. Batch
  validates all statements *before* `BEGIN`, so a rejected statement can never
  commit a prefix. The tokenizer skips strings/quoted identifiers/comments —
  keep it that way (naive keyword search false-positives on literals).
- Wire protocol: `params` array = positional, object = named (`:@$` stripped
  server-side); blobs `{"$blob": base64}`; integral JSON numbers bind as int64,
  others float64; rows are arrays (dup column names survive); overflow past
  `max-rows` *or* `max-response-bytes` (default 16 MiB, `LITESERVE_MAX_RESPONSE_BYTES`)
  sets `truncated:true` instead of erroring (byte cap is enforced while
  scanning rows in `store.Query`, dropping the row that crosses it);
  BLOB-typed columns or invalid UTF-8 come back as `$blob`, other bytes as
  string; non-finite REALs (`Inf`/`NaN`) come back as those literal strings.
  `last_insert_id` is only populated for statements that actually insert —
  the driver's `LastInsertId` is connection-level and stale for
  UPDATE/DELETE, so `store` captures `last_insert_rowid()` on the dedicated
  connection around INSERT/REPLACE (verb via `statementVerbOf`, `WITH…INSERT`
  included) and zeroes it otherwise. Error mapping uses primary SQLite code
  (`& 0xff`): BUSY/LOCKED/INTERRUPT/CANTOPEN and context-deadline timeouts
  (`504 timeout`) are `retryable`; `ValidationError` → `400 invalid_sql`
  (checked before SQLite codes, also through `BatchError.Unwrap`). Keep
  `internal/client/client.go` and `internal/httpapi` conversion in sync when
  changing this. The `database/sql` driver (`pkg/driver.go`) reuses the internal
  client: writable txs buffer `Exec` and flush one batch on `Commit` (`Query`
  errors, `Exec` returns placeholder `0/0` results — real per-statement results
  are discarded at commit); truncated results surface as `driver.ErrTruncated`
  after the last row; never return `driver.ErrBadConn` for server errors (it
  would make `database/sql` retry writes). Driver DSN is a URL with a required
  `?token=…` — parse errors must never echo the DSN/token.
- Backups: `VACUUM INTO` a temp file in the DB directory (destination must not
  exist; never copy `.db`/`-wal`/`-shm` files), `integrity_check` the snapshot
  before upload, gzip, raw-DB SHA-256 as `x-amz-meta-sha256`, single-part PUT,
  single-flight (concurrent manual → 409, no queue; scheduled attempts skip;
  the shutdown backup instead waits for the slot — see Shutdown). Retention is
  forever — never prune. Needs ~DB-size temp space for the snapshot plus its
  compressed copy; stale `.liteserve-*` temp files older than 24h are swept at
  `store.Open`. At startup the manager seeds `/admin/status` from the newest
  bucket object (`SeedStatusFromLatest`, never overwriting a backup this
  process took). S3 client retries transient failures (3 attempts, backoff;
  PUT bodies are rewound only if `io.Seeker`), sets a 30s response-header
  timeout, and `Latest` streams list pages instead of loading every key.
  In `s3.go`, sign last: SigV4 signs host + headers set at signing time, so
  set headers/payload hash before `sign` (signing runs per attempt).
- Restore: server must be stopped (operator's responsibility, not enforced).
  `--latest` is the default (omitting `--object` also means latest);
  `--latest` with `--object` is a usage error. Refuses to overwrite
  db/`-wal`/`-shm`/`-journal` without `--force`; verifies SHA-256 metadata
  when present + `integrity_check`, fsyncs the temp file, stages existing
  sidecars aside (renamed `*.liteserve-old`), atomic rename, then deletes the
  staged files — if the rename fails the sidecars are renamed back so the old
  DB + WAL stay intact. Never delete sidecars *before* the rename.
  No auto-restore on boot.
- Shutdown: HTTP drains 15s, then a final backup on a *fresh* background
  context (the signal context is already cancelled) — don't reuse it. The
  final backup retries on `ErrInProgress` until its 5m context expires (a
  scheduled backup cancelled by the signal still has to release the
  semaphore), and a failed shutdown backup makes `serve` exit 1, not 0.
  Signal handling is manual (`signal.Notify` + cancel): a *second* signal
  exits immediately instead of being ignored during the final backup.
  `http.Server` sets ReadTimeout/WriteTimeout from `query-timeout` (+30s/+1m)
  and IdleTimeout 2m; `/admin/backup` extends its own write deadline via
  `http.NewResponseController` — `statusRecorder.Unwrap()` must stay so the
  controller can reach the connection.

## Tests
- No external services: `t.TempDir()` DBs, `httptest` servers, fake S3
  (`internal/backup/manager_test.go`, `internal/app/app_test.go`).
- Config/app tests must clear ambient env (`LITESERVE_*`, `STORAGE_*`, `PORT`,
  `DATABASE_PATH`) with `t.Setenv(k, "")` — see `clearEnv` in
  `internal/config/config_test.go`; `Load` reads the real environment.
- `TestBackupOnShutdown` sends SIGTERM to its own process.
- Failure paths have dedicated tests — keep them in sync when touching this
  code: statement validation/trigger bodies/last_insert_id/byte cap
  (`internal/store/store_test.go`), error classification incl. timeouts and
  the Inf response (`internal/httpapi/server_test.go`), S3 retry/endpoint
  validation (`internal/backup/s3_test.go`), checksum mismatch, failed-restore
  sidecar preservation and status seeding (`internal/backup/manager_test.go`),
  positional-arg rejection and `-h` exit 0 (`internal/app/app_test.go`),
  secret-free flag help (`TestFlagHelpDoesNotLeakSecrets` in config tests),
  driver tx buffering/DSN/truncation and RETURNING routing
  (`internal/httpapi/driver_test.go`, `TestQueryReturningWriteViaClient`).

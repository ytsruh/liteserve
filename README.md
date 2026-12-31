<p align="center">
  <img src="liteserve.jpeg" alt="LiteServe — SQLite as a server, powered by Go" width="900">
</p>

# LiteServe

**SQLite as a server.** A single-node SQLite database served over HTTP from one Go binary — no CGo, no high availability, no replication. One process, one database file.

Centralise a SQLite file behind a HTTP API, talk to it from anywhere with a bearer token, and get automatic hourly backups to S3-compatible storage.

> ⚠️ **No TLS in v1.** LiteServe speaks **plain HTTP only** — there is no built-in HTTPS listener or certificate management. Run it behind a TLS-terminating platform (e.g. Railway's edge presents an HTTPS endpoint and forwards HTTP internally) or on a private network/VPN. Exposed directly on the public internet over HTTP, tokens and data travel in plaintext.

## Dependencies

Only one: [`modernc.org/sqlite`](https://modernc.org/sqlite) (pure-Go SQLite) and its transitive dependencies.

## Go driver (`database/sql`)

Go applications talk to LiteServe through the standard library — no custom client to learn. Import [`pkg/driver.go`](driver.go) (package `driver`, it registers the `"liteserve"` driver) and use `sql.Open` as usual; ORMs, `sqlx`, migration tools and anything else taking a `*sql.DB` work unchanged.

```go
import (
	"database/sql"

	_ "github.com/ytsruh/liteserve/pkg" // package driver; registers "liteserve"
)

db, err := sql.Open("liteserve", "liteserve://db.example.com:8080?token=change-me")
// …or with a custom HTTP client (TLS, timeouts):
// db := sql.OpenDB(driver.NewConnector("https://db.example.com", token, httpClient))
```

The DSN is a URL — scheme `liteserve`/`http`/`https`, host, optional base path, and a required `?token=…` parameter. Transaction semantics follow LiteServe's no-sessions design (NG3 in [`GOALS.md`](GOALS.md)): a writable transaction buffers `Exec` calls and flushes them as one atomic batch on `Commit` (max 1000 statements); `Query` inside such a transaction errors explicitly (buffered writes are invisible until commit — use a read-only transaction for reads); `Exec` inside a transaction returns a placeholder `0/0` result, since real `RowsAffected`/`LastInsertId` are only known at commit. Outside a transaction, `QueryRow("INSERT … RETURNING id")` works. Results exceeding the server's row/response caps end with `driver.ErrTruncated` from `rows.Err()` rather than silently truncating. Server errors surface as `*driver.Error` (`errors.As`) with `Code`, `SQLiteCode`, `Retryable` and, for batch commits, `StatementIndex`. Admin operations (`/admin/backup`, `/admin/status`) are not part of `database/sql`; use the `liteserve backup` command or plain HTTP. → [`pkg/driver.go`](driver.go) package docs for the full list of limitations.

## Examples

Runnable Go programs live in [`examples/`](examples/README.md): a basic driver client (`examples/01-basic`) and a small tasks HTTP server with a random workload mode (`examples/02-notes-api`). They double as fixtures for the subprocess end-to-end suite in [`e2e/`](e2e/e2e_test.go), which runs under `go test ./...`.

## Logging

`serve` writes JSON logs (via `log/slog`, Info and above) to **both** stdout — unchanged, for platform log collectors — and a daily log file:

- **Location:** `<data-path dir>/logs/liteserve-YYYY-MM-DD.log` (UTC calendar day), e.g. `--data-path data/liteserve.db` → `data/logs/…` beside the database and its `-wal`/`-shm` sidecars. Always on for `serve`; if the log directory cannot be created/opened, `serve` exits immediately with a config error (exit 2) rather than running without its log file.
- **S3 upload:** when a day rolls over, the finished file is gzip-uploaded to `<bucket>/logs/YYYY/MM/DD/liteserve-YYYY-MM-DD.log.gz` (separate from the `backups/` prefix restore scans). Days missed while the server was down are uploaded by a sweep at the next startup. Uploads are best-effort: failures are logged and retried next startup, never affecting serving. The still-open current day is **not** uploaded.
- **Retention:** local log files are kept for the last `--log-retention-days` days (**30 by default**, `LITESERVE_LOG_RETENTION_DAYS`; `0` keeps forever). Older files are deleted — regardless of whether they were uploaded — at startup (after the upload sweep) and after each daily rotation upload; deletions of never-uploaded files are logged as a warning. Copies in S3 are not affected by this local pruning. Docker/ephemeral deployments need a volume over the data directory or logs (and the database) are lost on container restart.
- **Async delivery:** logging runs on dedicated per-sink writer goroutines behind bounded queues, so a stalled disk or stdout pipe never blocks request handling. If a sink stalls long enough to fill its queue, bulk (Info) records are dropped first — drops and write failures are counted and reported in the log stream itself; Warn/Error records get priority and a brief wait for queue space. On shutdown the queues drain (bounded) before exit.

<p align="center">
  <img src="liteserve.jpeg" alt="LiteServe — SQLite as a server, powered by Go" width="900">
</p>

# LiteServe

**SQLite as a server.** A single-node SQLite database served over HTTP from one Go binary — no CGo, no high availability, no replication. One process, one database file.

Centralise a SQLite file behind a HTTP API, talk to it from anywhere with a bearer token, and get automatic hourly backups to S3-compatible storage.

> ⚠️ **No TLS in v1.** LiteServe speaks **plain HTTP only** — there is no built-in HTTPS listener or certificate management. Run it behind a TLS-terminating platform (e.g. Railway's edge presents an HTTPS endpoint and forwards HTTP internally) or on a private network/VPN. Exposed directly on the public internet over HTTP, tokens and data travel in plaintext.

## Dependencies

Only one: [`modernc.org/sqlite`](https://modernc.org/sqlite) (pure-Go SQLite) and its transitive dependencies.

## Logging

`serve` writes JSON logs (via `log/slog`, Info and above) to **both** stdout — unchanged, for platform log collectors — and a daily log file:

- **Location:** `<data-path dir>/logs/liteserve-YYYY-MM-DD.log` (UTC calendar day), e.g. `--data-path data/liteserve.db` → `data/logs/…` beside the database and its `-wal`/`-shm` sidecars. Always on for `serve`; if the log directory cannot be created/opened, `serve` exits immediately with a config error (exit 2) rather than running without its log file.
- **S3 upload:** when a day rolls over, the finished file is gzip-uploaded to `<bucket>/logs/YYYY/MM/DD/liteserve-YYYY-MM-DD.log.gz` (separate from the `backups/` prefix restore scans). Days missed while the server was down are uploaded by a sweep at the next startup. Uploads are best-effort: failures are logged and retried next startup, never affecting serving. The still-open current day is **not** uploaded.
- **Retention:** local log files are kept for the last `--log-retention-days` days (**30 by default**, `LITESERVE_LOG_RETENTION_DAYS`; `0` keeps forever). Older files are deleted — regardless of whether they were uploaded — at startup (after the upload sweep) and after each daily rotation upload; deletions of never-uploaded files are logged as a warning. Copies in S3 are not affected by this local pruning. Docker/ephemeral deployments need a volume over the data directory or logs (and the database) are lost on container restart.
- **Async delivery:** logging runs on dedicated per-sink writer goroutines behind bounded queues, so a stalled disk or stdout pipe never blocks request handling. If a sink stalls long enough to fill its queue, bulk (Info) records are dropped first — drops and write failures are counted and reported in the log stream itself; Warn/Error records get priority and a brief wait for queue space. On shutdown the queues drain (bounded) before exit.

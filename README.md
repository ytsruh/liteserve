<p align="center">
  <img src="liteserve.jpeg" alt="LiteServe — SQLite as a server, powered by Go" width="900">
</p>

# LiteServe

**SQLite as a server.** A single-node SQLite database served over HTTP from one Go binary — no CGo, no high availability, no replication. One process, one database file.

LiteServe sits between [libSQL](https://github.com/tursodatabase/libsql) and [rqlite](https://github.com/rqlite/rqlite) in spirit, but deliberately drops the hard parts: consensus, clustering, and replica sync. What's left is the useful core — centralise a SQLite file behind a simple HTTP API, talk to it from anywhere with a bearer token, and get automatic hourly backups to S3-compatible storage.

> ⚠️ **No TLS in v1.** LiteServe speaks **plain HTTP only** — there is no built-in HTTPS listener or certificate management. Run it behind a TLS-terminating platform (e.g. Railway's edge presents an HTTPS endpoint and forwards HTTP internally) or on a private network/VPN. Exposed directly on the public internet over HTTP, tokens and data travel in plaintext.

## Dependencies

Only one: [`modernc.org/sqlite`](https://modernc.org/sqlite) (pure-Go SQLite) and its transitive dependencies.

## Features

- **One static Go binary** — `CGO_ENABLED=0`, no CGo, runs in a scratch Docker image, under systemd, or directly. Deployment-agnostic.
- **SQLite in WAL mode** (`modernc.org/sqlite`, pure Go) — many concurrent readers, one serialised writer, `foreign_keys` on, configurable `synchronous` durability (`NORMAL` default).
- **Simple HTTP/JSON API** — `POST /v1/query`, `POST /v1/execute`, atomic `POST /v1/batch`, plus `/healthz`, `/readyz`, and admin backup/status endpoints. Structured errors with SQLite error codes.
- **Stateless transactions** — single statements auto-commit; multi-statement atomicity is one batch request (all-or-nothing). No server-side sessions to manage.
- **Your migrations, your way** — apps run their own DDL through `execute`/`batch` like any other SQL; a migration sent as one batch is atomic.
- **Hourly S3 backups** — `VACUUM INTO` snapshot → gzip → SHA-256 → S3-compatible storage (hand-rolled SigV4 client, no AWS SDK), plus a final snapshot on shutdown. On-demand backups and `restore` by command. Retention: keep forever (never pruned).
- **Bearer-token auth** — one static token (`LITESERVE_TOKEN`, mandatory), constant-time compared, covering every SQL and admin endpoint.
- **Go client library** — `pkg` (package `liteserve`): `Query`, `Exec`, `Batch`, `Transact`. Blobs round-trip natively.
- **Guardrails built in** — request body / timeout / row limits, optional rate limiting, JSON logging (secrets never logged), graceful shutdown.

## Limitations

- **No TLS** (see the warning above) — safe only behind a TLS-terminating platform/proxy or a private network.
- **No high availability** — one process, one machine. If it's down, the database is down; recovery is a manual restore from S3.
- **Single writer** — SQLite serialises writes; clients sharing one database contend for it, and a long write batch blocks other writers (readers continue under WAL).
- **Single-token trust model** — whoever holds the token has full SQL access, including `DROP TABLE`. No per-app isolation or read-only tokens yet.
- **No interactive transactions** — no `BEGIN` held open across HTTP requests; restructure such workflows as a single batch.
- **Hourly backup RPO** — up to ~1 hour of data can be lost; no point-in-time recovery. Backups accumulate forever unless you set S3 lifecycle rules. Uploads are single-part (no multipart) — very large snapshots may time out.
- **Restore is downtime** — restoring requires stopping the server and running `liteserve restore`.
- **Go client only for now** — a `database/sql` driver and a Node client are planned later; the HTTP contract is language-agnostic.

Full limitation and tradeoff detail: see [Limitations & tradeoffs](docs.md#limitations--tradeoffs).

## Quick start

```sh
# Build
go build -o liteserve .

# Run (HTTP only — see the TLS warning above)
LITESERVE_TOKEN=change-me ./liteserve serve --addr :8080 --data-path ./data.db
```

```sh
# Use it over HTTP
curl -s localhost:8080/v1/execute \
  -H "Authorization: Bearer change-me" -H 'Content-Type: application/json' \
  -d '{"sql":"CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)"}'

curl -s localhost:8080/v1/execute \
  -H "Authorization: Bearer change-me" \
  -d '{"sql":"INSERT INTO notes(body) VALUES(?)","params":["hello"]}'

curl -s localhost:8080/v1/query \
  -H "Authorization: Bearer change-me" \
  -d '{"sql":"SELECT id, body FROM notes"}'
# → {"columns":["id","body"],"rows":[[1,"hello"]],"truncated":false}
```

Or use the Go client:

```go
client := liteserve.New("http://localhost:8080", "change-me")
res, err := client.Query(ctx, "SELECT id, body FROM notes")
_, err = client.Transact(ctx, func(tx *liteserve.Tx) error {
    tx.Exec("INSERT INTO notes(body) VALUES(?)", "buffered, atomic on commit")
    return nil
})
```

With S3 backups:

```sh
export LITESERVE_S3_BUCKET=my-backups
export LITESERVE_S3_ACCESS_KEY_ID=... LITESERVE_S3_SECRET_ACCESS_KEY=...
./liteserve serve        # hourly snapshots while it runs
./liteserve restore --latest --force   # server stopped; refuses overwrite without --force
```

## Documentation

**[docs.md](docs.md)** has the complete technical reference: architecture, API contract, configuration, transactions model, backup/restore mechanics, deployment (Docker/Railway/systemd), full limitations and tradeoffs, and roadmap.

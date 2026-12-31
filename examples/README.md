# LiteServe examples

Two runnable Go programs that talk to a LiteServe server through the
public `database/sql` driver (`github.com/ytsruh/liteserve/pkg`). They
double as the fixtures for the end-to-end suite in [`../e2e/`](../e2e/e2e_test.go):
if the server or driver breaks, `go test ./...` fails here too.

No S3 configuration is needed for either example — `serve` runs fine
with backups disabled. See "Backups" below.

## 0. Start the server

Build once, then run the server in its own terminal:

```sh
CGO_ENABLED=0 go build -trimpath -o liteserve .
LITESERVE_TOKEN=change-me ./liteserve serve --addr 127.0.0.1:8080 --data-path ./data.db
```

Both examples default to `http://127.0.0.1:8080` with token `change-me`;
override with `LITESERVE_URL` / `LITESERVE_TOKEN` (or `-url` / `-token`
flags on example 01, `-liteserve-url` / `-liteserve-token` on example 02).

## 1. Basic driver program

The smallest useful client: ping, create a table, insert inside a
transaction, `INSERT … RETURNING`, update, select, delete — using only
`database/sql` and the driver. Safe to re-run (drops its table first).

```sh
go run ./examples/01-basic
# connecting to liteserve at http://127.0.0.1:8080
# created table notes
# inserted 2 notes in one transaction
# insert returning: id=3 body="sent via RETURNING"
# updated note 1: "buy milk!"
# notes now:
#   1: buy milk!
#   2: write docs
#   3: sent via RETURNING
# deleted "write docs"
# basic OK: 2 notes remaining
```

### The raw HTTP API, in passing

Go programs should use the driver, but the wire API is plain JSON if you
ever need it from another language or a shell script:

```sh
curl -s http://127.0.0.1:8080/v1/query \
  -H "Authorization: Bearer change-me" \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT id, body FROM notes ORDER BY id","params":[]}'
```

Writes go to `POST /v1/exec` (and atomic multi-statement writes to
`POST /v1/batch`); reads to `POST /v1/query`. Full limits and error
semantics are documented in the repo-root `README.md` / package docs.

## 2. Notes/tasks HTTP server + workload

A small realistic service on the standard library only: JSON handlers
with timeouts, `INSERT/UPDATE … RETURNING`, a `complete` endpoint that
updates a task **and** writes an audit row in one atomic transaction,
`DELETE`, `/healthz`, and structured mapping of LiteServe errors
(retryable → 503).

Terminal 2 (serve mode, listens on `127.0.0.1:8090`):

```sh
go run ./examples/02-notes-api
```

Then exercise it from anywhere:

```sh
curl -s -X POST http://127.0.0.1:8090/tasks \
  -H 'Content-Type: application/json' -d '{"title":"buy milk"}'
curl -s http://127.0.0.1:8090/tasks
curl -s -X POST http://127.0.0.1:8090/tasks/1/complete
curl -s -X DELETE http://127.0.0.1:8090/tasks/1
```

Terminal 3 (workload mode — seeded random reads/writes against the
running server; a smoke tool, not a benchmark):

```sh
go run ./examples/02-notes-api -mode=workload -duration=10s -concurrency=8 -seed=1
# workload done: ops=… errors=0 (duration=10s concurrency=8 seed=1)
# workload OK: … ops, 0 errors
```

## Backups: deliberately not covered here (yet)

Neither example — nor the E2E suite that drives them — configures S3.
That is intentional for now: `serve` tolerates a missing/partial S3
setup, warns `s3 backups not available`, and serves normally with
backups disabled, which is exactly the configuration exercised here.

What that leaves untested end-to-end (covered today only by in-process
tests against a fake S3): the startup/shutdown snapshots, and a full
**backup → wipe → `liteserve restore` → serve** round-trip through the
real binaries. That's the planned next E2E phase. To try backups
manually, set `LITESERVE_S3_BUCKET` plus credentials (see
[`../.env.example`](../.env.example)) before starting the server, then
use `liteserve backup` / `liteserve restore`.

# LiteServe — Goals

Canonical record of what LiteServe is for, what it deliberately is not, and
where it is heading. Agents: read this before planning non-trivial work. If a
request conflicts with a non-goal, flag it instead of silently implementing.
The reference documentation describes how the system works today; this file
describes intent and direction.

## Mission

SQLite as a server: one static Go binary serving one SQLite file over
HTTP/JSON, with automatic S3 snapshots — the useful core of libSQL/rqlite-class
tools without consensus, clustering, or replication complexity.

## Goals

- **G1 — Single-binary, single-node simplicity.** One process, one database
  file, `CGO_ENABLED=0`, no CGo, stdlib-only apart from `modernc.org/sqlite`.
  *Done when:* it builds/runs identically via binary, scratch Docker, systemd.
- **G2 — Safe centralised access.** Concurrent WAL readers, one serialised
  writer; no interactive transactions — atomicity is one `Batch` request.
  *Done when:* batch atomicity + statement policy hold under tests
  (`internal/store/validate.go`, `store_test.go`).
- **G3 — Guardrails by default.** Body/row/response caps, query timeout,
  structured retryable errors, secrets never logged or printed in help.
  *Done when:* every endpoint enforces limits and the shared test suites pass.
- **G4 — Recoverable by default.** Hourly `VACUUM INTO` snapshots to S3
  (plus at startup and on shutdown), integrity-checked, SHA-256 verified on
  restore. *Done when:* backup→wipe→restore round-trips against fake S3.
- **G5 — Small, honest surface.** Documented limitations are features of the
  design, not TODOs in disguise. *Done when:* README, the reference docs,
  and this file agree.

Status: **v1 achieved** (G1–G5). Everything below is candidate future work,
not committed scope.

## Achieved

- **2026-12-31 — Example programs + subprocess E2E smoke suite**: `examples/01-basic` (driver CRUD) and `examples/02-notes-api` (tasks HTTP server + seeded workload) run against the real built binary in the root-level `e2e/` suite (untagged, part of `go test ./...`): boot via flags/env with backups disabled, unauthenticated-query 401, clean SIGTERM exits, and persistence across a full restart. A bounded concurrent volume phase (example 02 workload + direct-driver hammer, ~3s, exact survivor verification) runs on every pass; under `go test -race` the subprocess binaries are race-built and scanned for DATA RACE warnings, and `LITESERVE_E2E_KEEP=1` preserves DB/log artifacts for debugging. Backup→restore through real binaries is the next E2E phase, not yet covered.
- **2026-12-31 — R1 `database/sql` driver** (`sql.Open("liteserve", …)`):
  shipped as `pkg/driver.go` (package `driver` at the `pkg` root), built on
  the demoted `internal/client`. Buffered-transaction model per NG3, plus a
  small server extension: writes with `RETURNING` return rows on the query
  path, and query responses carry `column_types`.

## Non-goals (explicit — revisit only via the trigger)

- **NG1 — No HA/replication/Raft.** One process, one machine; backups are the
  recovery story. *Revisit when:* a real deployment loses data/availability
  to single-node downtime, not before.
- **NG2 — No built-in TLS in v1.** HTTP only; assume a TLS-terminating
  platform/proxy in front. *Revisit when:* a target deployment has no
  terminating proxy available.
- **NG3 — No interactive/session transactions.** No `BEGIN` held across
  requests. *Revisit when:* a concrete workflow cannot be restructured as
  one batch.
- **NG4 — No AWS SDK, no CGo.** Hand-rolled SigV4 S3 client over stdlib.
  *Revisit when:* hand-rolled signing demonstrably fails against a target
  S3-compatible store.
- **NG5 — No auto-restore on boot; restore is downtime by command.**
  *Revisit when:* restore drills show manual restore is the bottleneck in a
  real incident.
- **NG6 — Retention is forever (no pruning).** Storage growth is the
  operator's lifecycle-rule problem. *Revisit when:* backup storage cost or
  `Latest` scan cost actually hurts (see R4).

## Roadmap candidates (unprioritised)

Each item: why, and what "done" looks like. Promote by moving under
"Current priorities" with a date; don't silently start it.

- **R2 — Native TLS listener** (bring-your-own certs, optionally ACME).
- **R3 — Scoped/named tokens**, including read-only tokens. Auth middleware
  is the single seam; the hard part is the trust model, not the code.
- **R4 — Backup retention policies + WAL archiving / point-in-time recovery**
  (Litestream-style). Also fixes `Latest` needing a full-bucket scan.
  Multipart upload for very large snapshots belongs here too.
- **R5 — Advisory-lock endpoint** for migration coordination across replicas.
- **R6 — Metrics endpoint** beyond logs + `/admin/status`.
- **R7 — Node.js client.** HTTP/JSON contract is language-agnostic; note the
  int64 > 2^53 caveat such a client inherits.

## How to maintain this file

- One-line edits preferred; keep it short enough to read in one sitting.
- Completed goals/items move to a dated "Achieved" note — never silently
  delete history; reversing a decision gets a new Decision-log row.
- Update pointers to this file elsewhere instead of copying this list.
- Agents: update status here in the same change that does the work.

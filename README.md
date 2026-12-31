<p align="center">
  <img src="liteserve.jpeg" alt="LiteServe — SQLite as a server, powered by Go" width="900">
</p>

# LiteServe

**SQLite as a server.** A single-node SQLite database served over HTTP from one Go binary — no CGo, no high availability, no replication. One process, one database file.

Centralise a SQLite file behind a HTTP API, talk to it from anywhere with a bearer token, and get automatic hourly backups to S3-compatible storage.

> ⚠️ **No TLS in v1.** LiteServe speaks **plain HTTP only** — there is no built-in HTTPS listener or certificate management. Run it behind a TLS-terminating platform (e.g. Railway's edge presents an HTTPS endpoint and forwards HTTP internally) or on a private network/VPN. Exposed directly on the public internet over HTTP, tokens and data travel in plaintext.

## Dependencies

Only one: [`modernc.org/sqlite`](https://modernc.org/sqlite) (pure-Go SQLite) and its transitive dependencies.

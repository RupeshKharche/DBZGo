# DbzGO — PostgreSQL CDC Platform in Go

Phase 1 prototype: streams INSERT/UPDATE/DELETE from a single PostgreSQL database and prints events to stdout.

## Build

```sh
go build ./...
```

## Run (local dev)

Set environment variables:

- `PG_HOST`, `PG_PORT`, `PG_USER`, `PG_PASSWORD`, `PG_DATABASE`

Then:

```sh
go run ./cmd/cdc
```

PostgreSQL must have `wal_level=logical` and a replication slot/publication configured. See `deploy/docker-compose.yml`.

## Status

Phases 1-9 complete: repo skeleton, config (env + YAML/JSON), minimal CDC prototype, Kafka integration, recovery validation, snapshot (initial/never/snapshot_only), memory optimizations (sync.Pool), observability (health endpoints), fault tolerance (runbook). See `cdc-plan.md` for the full blueprint and `deploy/runbook.md` for operations.
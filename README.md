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
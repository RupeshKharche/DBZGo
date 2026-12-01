# Contributing

## Development

```sh
go build ./...
go vet ./...
go test -race ./...
golangci-lint run
```

## Integration tests

Integration tests use the `integration` build tag and require a live
PostgreSQL (`wal_level=logical`) and Kafka:

```sh
go test -tags=integration ./integration_test/
```

## Style

- Follow `gofmt`/`goimports`.
- Keep commits focused; reference the issue number.
- Add tests for new behavior.
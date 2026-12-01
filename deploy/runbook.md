# Operational Runbook — DbzGO CDC Connector

## Fault tolerance (Phase 9)

### Supervisor contract
- The connector process is designed to be supervised (systemd, Kubernetes, etc.).
- On a corrupted replication connection or visibility-guard failure the library panics; the process exits non-zero and the supervisor restarts it.
- Restart backoff is the supervisor's responsibility (e.g., Kubernetes `restartPolicy: Always` with crash-loop backoff). Do not disable restarts.
- On Kafka outage the producer retries indefinitely with backoff (up to 5s) while holding the flush lock; CDC stalls and PostgreSQL retains WAL. Memory stays bounded (channel 1000 + one batch).

### Poison messages
- MVP policy: a non-retryable Kafka error (unknown topic, message too large when skip is off) panics and crashes the loop. There is no DLQ in MVP.
- Operator action on a crash loop: inspect logs for the offending topic/message; either fix the broker side (create topic, raise max message size) or temporarily exclude the table from the publication, then restart.

### Graceful shutdown
- On SIGTERM/SIGINT: HTTP stops, connector closes (which closes the producer), in-flight batch drains up to 30s, then exit.
- Exit codes: 0 on clean shutdown, non-zero on failure.

### Replication slot hygiene
- Slot `cdc_slot` is created with `createIfNotExists`. On decommission, drop the slot manually to stop WAL retention.
- `resnapshot: true` cleans metadata for the slot and re-runs the snapshot on next start.

### Health probes
- Liveness: `GET /health` (port 8082) → 200.
- Readiness: `GET /ready` (port 8082) → 200 once the connector is ready, 503 otherwise.
- Metrics: `GET /metrics` (port from config, default 8080, library server) + `/status`, `/slot`.
- pprof: enabled only when `debugMode: true`.
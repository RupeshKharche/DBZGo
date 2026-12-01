# PostgreSQL CDC Platform in Go — Technical Blueprint (targets: ≤256 MiB RSS at 10k events/s; throughput/latency to be validated by §12 benchmarks)

**Project:** DbzGO — High-Performance, Low-Memory PostgreSQL CDC System
**Date:** 2026-11-01
**Status:** Plan (research + architecture, no implementation yet)
**Mandatory libraries:** `github.com/Trendyol/go-pq-cdc` (v1.13.x), `github.com/Trendyol/go-pq-cdc-kafka`

---

## Table of contents

1. Executive summary
2. Project scope and objectives
3. Debezium feature comparison
4. Library assessment
5. Functional and non-functional requirements
6. Architecture design
7. Critical correctness and reliability design
8. Low-memory and high-performance engineering
9. Event flow and transaction processing
10. Repository and code structure
11. Observability design
12. Benchmarking methodology
13. Testing strategy
14. Phased implementation roadmap
15. Risks, trade-offs, and open questions
16. Open technical decisions
17. Initial MVP definition and acceptance criteria
18. Final: recommended architecture (one concise summary)
19. Most critical technical decisions to validate early
20. First concrete implementation milestone
21. Prioritized next engineering tasks
22. Source citations (research)
23. Alternatives considered
24. Problem statement

---

## 1. Executive summary

We will build a PostgreSQL CDC platform on top of two already-mature Go libraries rather than from scratch: `Trendyol/go-pq-cdc` (the CDC engine: logical replication, pgoutput decoding, snapshot, visibility guard, metrics) and `Trendyol/go-pq-cdc-kafka` (the Kafka sink: batching producer, retry, routing). Our code becomes a thin wrapper: configuration, event shaping/handler, topic routing, observability wiring, deployment, and benchmark harness.

**Recommended architecture:** one connector process per PostgreSQL database (single-process, single-database), running the library's CDC engine and Kafka producer in-process. Horizontal scale is achieved by running one process per database/instance; the libraries already provide distributed snapshot coordination across workers via PostgreSQL metadata tables. This minimizes operational complexity while leaving room for future sharding.

**Delivery semantics:** at-least-once end-to-end. The libraries do not use Kafka transactions; the producer retries a batch until it succeeds (or the process exits), and only then calls `Ack()`, which advances the in-memory confirmed LSN that is flushed to PostgreSQL. Exactly-once is not claimed; duplicates after crash/recovery are expected and must be handled downstream (idempotent consumers or a dedup store). At-most-once is achievable only by acking before publish and is not recommended.

**Performance hypothesis:** Go's lower per-event allocation footprint and in-process (no JVM) memory model should reduce RSS and GC pauses versus Debezium, but this must be proven with the benchmark framework in §12. The libraries already ship a Debezium-vs-go-pq-cdc benchmark harness (`benchmark/`) that we will reuse and extend.

**Critical early validations (must be proven in Phase 1–3):**
1. Crash-recovery duplicate rate and recovery time (slot `confirmed_flush_lsn` semantics).
2. Memory stability under a single large streaming transaction (the `streamTxBuffer` accumulates per-XID messages until commit — unbounded).
3. Throughput ceiling of `segmentio/kafka-go` vs our target, and whether a `librdkafka`-based producer is needed.
4. Whether Debezium features we depend on (schema-change events, Avro/Schema Registry, SMTs (Single Message Transforms), outbox) must be reimplemented.

---

## 24. Problem statement

We need a PostgreSQL CDC platform that captures database changes via logical replication and publishes them to Kafka with low memory consumption, high throughput, and production reliability. Existing tooling (Debezium) provides broad feature coverage but runs on the JVM with higher memory footprint and operational complexity; a Go-based connector can reduce RSS/GC pressure and simplify deployment while reusing mature logical-replication and Kafka client libraries. The gap this plan addresses: a maintainable, extensible, production-grade Go CDC connector with measurable NFRs, benchmarked against Debezium, that does not claim guarantees (exactly-once) it cannot technically deliver.

---

## 2. Project scope and objectives

### In scope (MVP → production)
- Capture INSERT/UPDATE/DELETE (+ TRUNCATE, logical decoding messages) from one PostgreSQL database.
- Initial + incremental snapshot with chunking and crash resume.
- Publish to Kafka with batching, compression, retry, topic routing.
- At-least-once delivery with crash recovery via replication slot.
- Prometheus metrics + Grafana dashboards + health endpoints + structured logs.
- Docker + Kubernetes deployment, graceful shutdown, rolling upgrades.
- Benchmark harness comparing against Debezium.

### Out of scope / deferred (named explicitly)
- Exactly-once delivery across PG+Kafka (requires Kafka transactions + idempotent producer; not in libraries).
- Schema Registry / Avro / Protobuf serialization (handler can produce any bytes; no built-in schema evolution).
- Full DDL/schema-change events and per-record `schema` field in every data message (deferred; Debezium includes schema in every record, which we avoid for overhead). Compact per-table Debezium-format schema emission is in scope (see §5.1, §6.3, §8, §10).
- Multiple databases per process (one DSN per connector).
- Debezium SMTs (Single Message Transforms), outbox, field encryption, multi-source (MySQL/Oracle/etc.).
- Dynamic config reload.
- `librdkafka` producer (evaluate in benchmarking phase; default to segmentio).

### Objectives (measurable)
- Memory: steady-state RSS ≤ 256 MiB at 10k events/s sustained; no unbounded growth over 24h soak.
- Throughput: ≥ 50k events/s single instance on modest hardware (to be validated; library publishes no number, measure in Phase 10).
- Latency: p99 end-to-end ≤ 500 ms at 10k events/s.
- Recovery: resume from crash within 30 s; duplicates ≤ 1 batch window.
- Loss: zero committed-event loss (at-least-once).

---

## 3. Debezium feature comparison

| Capability | Debezium PG connector | go-pq-cdc + kafka connector | Status |
|---|---|---|---|
| Logical replication (pgoutput) | yes (wal2json/pgoutput) | yes (pgoutput) | Existing |
| Proto v1/v2 streaming | yes | yes (configurable) | Existing |
| Initial snapshot | yes (multiple modes) | yes (chunked, distributed, resume) | Existing |
| Incremental snapshot | yes | yes (snapshot modes) | Existing |
| INSERT/UPDATE/DELETE/TRUNCATE | yes | yes | Existing |
| Composite PK / tables w/o PK | yes (requires PK for ordering) | yes (replica identity required) | Existing (different constraint) |
| TOAST | yes (placeholder handling) | yes (unchanged column handling) | Existing |
| Data type conversion | yes (rich) | pgx decoding into Go types (handler shapes) | Partial — handler must map |
| JSON/JSONB | yes | decoded by pgx | Existing |
| Transaction boundaries/metadata | yes (tx metadata topic) | XID + commit LSN exposed | Partial — no separate tx topic |
| DDL/schema changes | yes (schema change topic + Connect schema in every record) | relation cache updated; we emit a Debezium-format Connect schema record on relation version bump | Partial — low-overhead Debezium-format schema emission (new) |
| Schema Registry (Avro/Protobuf) | yes | no | Gap — optional |
| Debezium envelope format | yes | no (handler defines) | Gap — implement if compatibility needed |
| Tombstones on delete | yes | handler's choice | Partial |
| Outbox pattern | yes | no | Gap |
| SMTs (Single Message Transforms) | yes | no | Gap |
| Multi-DB / multi-connector | yes (one per DB) | one per DB | Equivalent |
| Kafka transactions / EOS (exactly-once semantics) | yes (optional) | no | Gap — not claimed |
| Dead-letter queue | yes | skipOversized only | Partial |
| Heartbeat / WAL protection | yes | yes (heartbeat table) | Existing |
| Visibility guard (standby lag) | no (Debezium doesn't) | yes (unique) | Extra capability |
| Failover slots (PG17) | yes | partial (slot config) | Deferred — scope out or assign validation to a phase with a concrete test |
| Metrics (Prometheus) | yes (JMX) | yes (Prometheus) | Existing |
| Distributed snapshot workers | no | yes | Extra capability |

**Essential for initial implementation:** logical replication streaming, initial/incremental snapshot, PK handling, TOAST, heartbeat, retry, checkpointing, metrics, K8s deployment. **Defer:** schema-change events, Schema Registry, SMTs (Single Message Transforms), outbox, EOS (exactly-once semantics), DLQ beyond oversized, dynamic config.

---

## 4. Library assessment

### 4.1 `Trendyol/go-pq-cdc`

**Version reviewed:** v1.13.16 (go.mod: `go 1.25.0`). Cloned at research time.

**Architecture:**
- `Connector` interface: `Start`, `WaitUntilReady`, `Close`, `GetConfig`, `SetMetricCollectors`.
- Normal mode: sets up publication, slot, snapshotter, stream (`replication.Streamer`), heartbeat, timescaleDB, HTTP/metrics server.
- Snapshot-only mode: minimal path, no slot.
- `replication.stream`: two goroutines — `sink` (reads WAL from socket, decodes, buffers) and `process` (delivers to listener, applies visibility guard). Plus status-update loop and optional guard/replica goroutines.
- `messageCH chan *Message` (buffered 1000) between sink and process.
- `messageBuffer`: one-message look-ahead so last DML's WAL pos can be rewritten to transaction-end LSN. O(1) memory per transaction.
- `streamTxBuffer`: per-XID `map[uint32][]*Message` for proto v2 streaming transactions; messages held until STREAM COMMIT, discarded on STREAM ABORT (with sub-transaction truncation). **Unbounded per transaction.**
- `ListenerFunc(ctx *ListenerContext)` synchronous; `ctx.Ack()` advances `confirmedXLogPos` in memory (flushed to PG asynchronously). This is the checkpoint coupling point.
- `visibilityGuard`: holds first message of a transaction until commit visible on primary; optional replica standby replay wait. Fail modes closed/open.
- Snapshot: chunk-based (integer range / CTID block / offset), distributed coordinator+workers via DB metadata, crash resume, resnapshot.

**PostgreSQL support:** proto v1 (PG 10+) and v2 (PG 14+). Logical decoding messages on PG 14+.

**Memory patterns:** bounded channel (1000) provides backpressure; one-message look-ahead; but streaming-tx buffer is unbounded; relation cache holds `*format.Relation` per OID; decoded rows are `map[string]any`. GC pressure from per-event maps.

**Error handling:** corrupted connection → panic (relies on process supervisor restart). Visibility guard failure → panic. Retry with backoff for snapshot. Slot capture retries.

**Extension points:** `ListenerFunc`, `SetMetricCollectors`, snapshot handler, publication config, slot config, visibility guard, heartbeat.

**Capabilities/limitations:** Provides visibility guard, streaming-tx handling, TOAST handling, chunked distributed snapshots, heartbeat WAL protection, Prometheus metrics. Limitations: panic-based recovery (needs supervisor), unbounded streaming-tx buffer, no EOS (exactly-once semantics), segmentio producer (in kafka lib), no schema registry.

### 4.2 `Trendyol/go-pq-cdc-kafka`

**Version reviewed:** depends on go-pq-cdc v1.13.16 (go 1.25.0).

**Architecture:**
- `Connector` wraps a `cdc.Connector` and a `producer.Producer` (segmentio/kafka-go Writer).
- `listener` converts CDC `*format.*` into `*Message` (map[string]any), applies user `Handler` → `[]kafka.Message`, routes topics, chunks if > batch size limit, calls `producer.Produce`.
- `Batch`: accumulates messages, flushes on size/bytes/ticker; **retries flush indefinitely** with backoff (5s cap) until success or `Close`. Ack (`lastAckCtx.Ack()`) only after successful flush. This is the at-least-once guarantee.
- `ResponseHandler`: per-message success/error callbacks; `BatchResponseHandler` optional batch-level success.
- SkipOversizedMessages; isFatalError classification; panic on fatal (unknown topic etc.).

**Kafka features:** SASL/TLS (SCRAM-SHA512), compression (0-4), balancers (Hash/LeastBytes/RoundRobin/ReferenceHash/CRC32/Murmur2), required acks, auto topic creation, metadata TTL, max attempts.

**Limitations:** no Kafka transactions; no DLQ beyond skip; `Writer.BatchBytes = MaxInt` (relies on custom Batch byte limit); `BatchTimeout = time.Nanosecond` (immediate); producer flush holds `flushLock` blocking AddEvents during outage (bounded memory, but stalls CDC). Single writer per connector.

**Capabilities/limitations:** Provides at-least-once Kafka publishing with ordering within a batch. Requires external supervisor for panic recovery and monitoring of retry storms.

---

## 5. Functional and non-functional requirements

### 5.1 PostgreSQL CDC (functional)
- Snapshot: initial + incremental; chunked; distributed workers; crash resume; snapshot-only mode.
- Ad-hoc (on-demand) snapshot triggering: **not yet designed.** Needs a mechanism to run a snapshot while streaming (signal, HTTP endpoint, or separate snapshot-only Job). To be specified later.
- Stream: INSERT/UPDATE/DELETE/TRUNCATE; logical decoding messages.
- Filtering: publication tables/columns; query conditions; table→topic mapping (kafka lib).
- PK/composite PK handling via publication replica identity.
- Type conversion: via pgx decoding; handler responsible for final shape.
- JSON/JSONB: decoded by pgx.
- Tx boundaries: XID + commit LSN exposed per message; no separate transaction topic (gap).
- DDL: relation changes update the in-memory cache and trigger a low-overhead schema re-emit (new requirement); no full DDL event needed.
- Schema emission (optional, config-gated, Phase 4+): emit each table's column schema in **Debezium's Connect schema JSON format** to a dedicated schema topic, once per table and on relation version bump. Sourced from `*format.Relation` columns + PK info; cached; never per row. PG type → Connect type mapping required, following Debezium's type conversion rules. Low overhead. Not a hard MVP acceptance criterion.
- Slot/publication management: create-if-not-exists, activity checker.
- WAL position tracking/recovery: confirmed_flush_lsn.
- Restarts/interruptions: handled by library; panic + supervisor.
- Large transactions: proto v2 streaming; streamTxBuffer holds until commit.
- Tables w/o PK: require replica identity (FULL or index).
- TOAST: handled (unchanged columns).
- Configurable publication/slot: yes.

### 5.2 Kafka (functional)
- Topic naming/routing: TableTopicMapping + partition table parent resolution.
- Serialization: handler returns `[]kafka.Message` (bytes); any format.
- Schema evolution: not built-in (gap).
- Batching: size + bytes + ticker.
- Compression: 0-4.
- Producer tuning: acks, max attempts, timeouts, balancer.
- Delivery acks: after successful flush.
- Retry/failure: indefinite retry with backoff; fatal panic on non-retryable.
- DLQ: skipOversized only; poison-message decision (crash vs skip) and a skip-count metric to be resolved in Phase 2, with an operational runbook if deferred.
- Partition ordering: per-topic partition by key/balancer.
- Tx-aware publishing: at-least-once per batch; no Kafka tx.
- Outages: retry blocks; memory bounded by batch buffer + channel.
- Backpressure: propagates via synchronous listener + bounded channel.
- Multi-topic/multi-table: yes.
- Schema topic: dedicated topic (configurable name) for compact per-table schema records; routing handled by emitter.

### 5.3 Operational
- Dynamic config: no (gap).
- Graceful shutdown: yes (30s timeout).
- Health checks: HTTP server (metrics port).
- Metrics: Prometheus.
- Structured logging: slog.
- Config validation: yes.
- Secrets: env/secret mount (app responsibility).
- Docker/K8s: yes.
- Rolling upgrades: process restart; slot preserved.
- Slot cleanup: manual / resnapshot cleanup.
- Security (new): PostgreSQL TLS mode, least-privilege DB roles (replication/slot/publication/heartbeat table GRANTs), slot/publication ownership, secret injection (env or mounted file), container non-root user. Required before production deployment.

### 5.4 Non-functional targets

| Metric | Target (initial) | Validation |
|---|---|---|
| RSS steady-state @10k eps | ≤ 256 MiB | soak 24h, Prometheus process metrics |
| RSS @100k eps | ≤ 512 MiB | stress |
| Heap alloc/event | ≤ 2 KiB | `go test -benchmem` / pprof |
| Throughput single instance | ≥ 50k eps (TBD) | benchmark |
| p99 E2E latency @10k eps | ≤ 500 ms | benchmark |
| GC pause p99 | ≤ 5 ms | GODEBUG=gctrace |
| Recovery time | ≤ 30 s | fault injection |
| Duplicate rate post-crash | ≤ 1 batch (≤ 2000 msgs) | fault injection |
| Event loss | 0 | reconciliation |
| CPU @10k eps | ≤ 2 cores | profile |
| Large tx (1M rows) | no OOM; completes | test |
| WAL retention under backpressure | bounded by slot; alert | metrics |

Where exact targets can't be set, propose realistic initial targets and validate via benchmark (§12).

---

## 6. Architecture design

### 6.1 Recommended deployment model

**Single-process connector per PostgreSQL database.** Rationale: the libraries are built around one DSN/slot/publication per connector; multi-DB would require N connectors in one process (more complexity, shared failure domain). Horizontal scale = N processes (one per DB), orchestrated by K8s. Distributed snapshot already coordinates multiple worker processes via DB metadata tables, so snapshot parallelism is preserved.

Trade-offs:
- Pros: simple failure domains, independent scaling, matches library design, easy rolling upgrades.
- Cons: N processes for N DBs; no shared memory. Acceptable.
- Availability: one process per DB is a single point of failure for that database's CDC; RTO/RPO and failover (slot on standby, process restart on a new node) must be documented, or single-instance availability stated as a limit.

### 6.2 High-level architecture

```
┌──────────────────────────────── PostgreSQL instance ───────────────────────────────┐
│  Publication ──► Replication Slot ──► WAL stream (pgoutput, proto v1/v2)           │
└──────────────────────────────────────┬────────────────────────────────────────────┘
                                       │ TCP (logical replication)
┌──────────────────────────────────────▼────────────────────────────────────────────┐
│  Connector process (Go)                                                           │
│  ┌─────────────┐  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────┐   │
│  │ Snapshotter │  │ CDC Stream   │  │ Visibility   │  │ Heartbeat            │   │
│  │ (chunks,    │  │ sink+process │  │ Guard        │  │ (WAL protection)     │   │
│  │  workers)   │  │ goroutines   │  │              │  │                      │   │
│  └──────┬──────┘  └──────┬───────┘  └──────┬───────┘  └──────────┬───────────┘   │
│         │                 │                 │                     │               │
│         └────────────┬────┴─────────────────┴─────────────────────┘               │
│                      ▼                                                            │
│              ListenerFunc (our handler)                                            │
│                      │                                                            │
│                      ▼                                                            │
│              Kafka Producer (Batch) ──► segmentio/kafka-go Writer                  │
│                      │                                                            │
│                      ▼                                                            │
│              Ack() ──► confirmedXLogPos (flushed to PG via status update)         │
│                                                                                   │
│  HTTP server: /metrics (Prometheus), /health, /ready                              │
└──────────────────────────────────────┬────────────────────────────────────────────┘
                                       │
                                       ▼
                              Kafka cluster (topics per table)
```

### 6.3 Component-level architecture

| Component | Owner | Responsibility |
|---|---|---|
| Config provider | ours | load YAML/JSON, validate, secrets, defaults |
| CDC source | library | PG connection, publication, slot, stream, snapshot |
| Snapshot engine | library | chunked distributed snapshot, resume |
| WAL event processor | library | pgoutput decode, streaming tx, buffering |
| Event router | ours (kafka lib) | table→topic, partition parent resolution |
| Event shaper / handler | ours | `Handler func(*Message) []kafka.Message` — domain mapping |
| Kafka sink | library (kafka) | batching, compression, retry, acks |
| Checkpoint manager | library (in-memory confirmed LSN + PG status) | coupling |
| Schema metadata | library (relation cache) + ours (schema emitter) | column mapping; emit Debezium-format Connect schema record on first sighting / relation version bump to schema topic |
| Metrics collector | library + ours | Prometheus registry |
| Lifecycle manager | ours | signal handling, graceful shutdown, supervisor-friendly |

**Connector construction sequence (new):** build CDC config → build kafka connector with handler → `Start` → `WaitUntilReady` → register `/health`/`/ready` on the library's HTTP server → block on signal → `Close` producer then connector. Graceful shutdown: on SIGTERM stop HTTP, close connector (closes producer), await in-flight batch up to 30s, then exit; document exit codes and K8s `restartPolicy`/backoff. Config: provide a complete example YAML covering all CDC/Kafka/App keys plus an explicit validation rule list; define `TableTopicMapping map[string]string` + partition-parent resolution algorithm with a worked example; add `SchemaTopic string` (default) config key.

### 6.4 End-to-end event flow (normal)

1. Postgres walsender sends XLogData (CopyData) over TCP.
2. `stream.sink` reads via `conn.ReceiveMessage` (connMu held only for read), decodes pgoutput into `*format.*`, applies one-message look-ahead (`messageBuffer`) or accumulates into `streamTxBuffer` for streaming tx.
3. Sink sends `*Message` to `messageCH` (buffered 1000) → backpressure if full.
4. `stream.process` receives, applies visibility guard (once per tx), calls `listenerFunc` (our kafka listener) synchronously.
5. Our listener: `newMessage` → `handler` → `[]kafka.Message`; topic routing; chunk if needed; `producer.Produce`.
6. Producer `Batch.AddEvents` accumulates; flushes on limit/bytes; `writeMessages` to Kafka; on success calls `lastAckCtx.Ack()` → `UpdateConfirmedXLogPos`.
7. Status update loop / keepalive reply flushes confirmed LSN to Postgres (standby status update).
8. On Kafka failure: `flushMessages` retries indefinitely with backoff, holding `flushLock` → blocks AddEvents → blocks listener → blocks process → messageCH fills → sink blocks → TCP backpressure → Postgres retains WAL. No data loss; memory bounded by channel (1000) + one batch.

### 6.5 Recovery flow

1. Process crash/panic → supervisor restarts.
2. New process: `slot.Create` (idempotent-ish; slot exists) → `Connect` → `stream.Open` starts replication from `lastXLogPos` (0 → confirmed_flush_lsn from slot) or snapshot LSN.
3. Events from last flushed confirmed LSN replayed → duplicates for any acked-but-not-flushed or in-flight batch.
4. Idempotent consumers or dedup by (LSN, XID, table) handle duplicates.
5. Snapshot resume: if snapshot in progress, `LoadJob` detects incomplete → resume chunks.

### 6.6 Goroutine/worker model

- Per connector: sink goroutine, process goroutine, status-update goroutine (if configured), heartbeat goroutine (if configured), timescale sync goroutine (if enabled), HTTP server goroutine, batch ticker goroutine, metric server.
- Snapshot: coordinator + N workers (configurable workers via instance count).
- Bounded: no per-event goroutines. Visibility guard/replica connections are long-lived.
- Risk: `StartBatchTicker` spawns one goroutine; `Close` stops via channel.

### 6.7 Buffering strategy

| Buffer | Size | Purpose | Risk |
|---|---|---|---|
| `messageCH` | 1000 (fixed in lib) | sink→process decoupling | fixed; memory ~O(1000 × event) |
| `messageBuffer` | 1 | last DML LSN rewrite | O(1) |
| `streamTxBuffer` | unbounded per XID | streaming tx accumulation | **OOM on huge tx** — see §8 |
| Producer `messages` | batchLimit (2000) + bytes (1MB) | Kafka batch | bounded |
| Relation cache | per OID | schema | grows with distinct tables |

### 6.8 Concurrency/synchronization

- `connMu` (mutex) guards socket reads/writes; held only briefly (read window ~300ms deadline).
- `mu` (RWMutex) protects `lastXLogPos`/`confirmedXLogPos`/`relation`.
- `flushLock` serializes producer flush; backpressure.
- Atomic flags for lifecycle.
- Listener is single-threaded (process goroutine) → ordering preserved per connector.

### 6.9 Interfaces/data contracts

Representative interfaces (ours; libraries already define theirs):

```go
// ours: top-level app
type App interface {
    Run(ctx context.Context) error
    Shutdown(ctx context.Context) error
}

// handler contract (from kafka lib)
type Handler func(event *cdc.Message) []kafka.Message

// our config wrapper
type Config struct {
    CDC   cdcconfig.Config      // go-pq-cdc
    Kafka kafkacfg.Connector   // go-pq-cdc-kafka (embedded)
    App   AppConfig             // ours: health port, log level, supervisor
}
```

Event data structure (from kafka lib `Message`):
```go
type Message struct {
    EventTime      time.Time
    TableName, TableNamespace string
    OldData, NewData map[string]any
    Type MessageType  // INSERT/UPDATE/DELETE/SNAPSHOT
    LSN pq.LSN
    TransactionID uint32
}
```

We should avoid redefining; consume library types. If we need a domain envelope, define an adapter in `internal/handler` that maps `*Message` → our domain struct, keeping the library type as the boundary.

---

## 7. Critical correctness and reliability design

### 7.1 PG LSN ↔ Kafka delivery coordination

Key entities:
- **WAL LSN / XLogPos**: current server WAL end (monotonic).
- **Commit LSN (FinalLSN)**: start of transaction's commit record; identifies tx visibility.
- **TransactionEndLSN**: end of commit record; rewritten as last message's WAL pos.
- **confirmed_flush_lsn (slot)**: position up to which consumer has confirmed processing; server won't recycle WAL below it.
- **Kafka producer acks**: broker acknowledgment of written batch.
- **Kafka offsets**: broker-side; not used as checkpoint (we use PG LSN).

Coupling mechanism in library:
- `ctx.Ack()` → `UpdateConfirmedXLogPos(LSN)` (in-memory, under `mu`).
- Flushed to PG via `sendRunStandbyStatusUpdate` (on keepalive reply, idle timeout 300ms, periodic status-update loop).
- On crash, slot retains `confirmed_flush_lsn` = last flushed value → replay from there.

**Invariant to maintain:** never call `Ack()` until the corresponding Kafka write is durably acknowledged (RequiredAcks≥1, ideally all ISR). The kafka library already does this (ack after successful flush). Our handler must not call `ctx.Ack()` independently; only the producer does. For filtered-out events (no topic), the kafka lib acks immediately after checking pending messages — acceptable (no Kafka write needed) but note partial-tx risk if some events in a tx are filtered and others aren't; the ack advances per last chunk's LSN, consistent.

### 7.2 Crash scenarios

| Scenario | Behavior | Risk |
|---|---|---|
| Crash during Kafka write | batch not acked → replay from last flushed LSN → duplicates | duplicates ≤ batch window |
| Crash after Kafka write before Ack flush to PG | duplicates up to batch window | same |
| Kafka outage | producer retries indefinitely holding lock; CDC stalls; PG retains WAL | WAL retention growth; alert |
| PG outage | stream read fails → panic → supervisor restart → reconnect | brief gap, no loss |
| Partial transaction publish | not possible for streaming tx (held until commit); for regular tx, messages published as they arrive, ack only at commit (last DML LSN) — if crash mid-tx, replay from before tx → whole tx replayed | duplicates, not partial |
| Out-of-order | single process, single stream → ordered by WAL; Kafka partition ordering by key | preserved per partition |
| Large tx | streaming buffer holds all; memory risk | see §8 |
| Snapshot→stream consistency | snapshot captures `pg_export_snapshot()` + LSN; stream starts at snapshot LSN; no gap/dup via LSN dedup in consumer | at-least-once at boundary |
| Slot WAL retention | confirmed_flush_lsn advances; if consumer slow, WAL retained → disk | alert + backpressure |
| Poison message | fatal error → panic; supervisor restart → same poison → crash loop | needs skip/DLQ; gap |
| Retry exhaustion | producer never gives up (indefinite); no exhaustion path except close | operational risk |
| WAL retention under backpressure | CDC stalls and retains WAL; needs a capacity model tying max outage duration to disk and justified alert thresholds (10/50 GB) | capacity model required |

### 7.3 Delivery semantics definition

- **At-least-once (achieved):** every committed PG change is published to Kafka at least once; duplicates possible after crash/recovery or during retries. Ordering preserved within a partition for a given key (Kafka guarantees).
- **At-most-once (not default):** would require ack before publish; not recommended; calling `ctx.Ack()` early in a handler breaks correctness. Add a code-review note (and, if useful, a wrapper) preventing direct `Ack` in handlers.
- **Exactly-once (NOT claimed):** would require Kafka transactions (idempotent producer + transactional writes) coordinated with PG LSN checkpoint, plus consumer-side dedup. Neither library supports Kafka transactions. Out of scope; if needed, build a transactional producer wrapper (significant) and a dedup store. Not in MVP.

### 7.4 Duplicate handling recommendation

Consumers must be idempotent or dedup using `(source_lsn, xid, table, pk)`. Attach LSN/XID to Kafka message headers for downstream dedup; header names: `source_lsn` (string, LSN text form), `source_xid` (string, decimal), `source_table` (string, `schema.table`); encodings documented and covered by contract tests. Drop the undefined domain adapter; consume the library `Message` type directly.

---

## 8. Low-memory and high-performance engineering

For each optimization: problem, benefit, approach, risk, validation.

1. **Bounded channels (existing).** `messageCH` size 1000. Problem: unbounded would OOM under backpressure. Benefit: memory cap. Risk: too small → throughput ceiling. Validation: benchmark throughput vs channel size.

2. **One-message look-ahead (existing).** `messageBuffer` holds only last DML. Problem: rewriting last DML's LSN to transaction-end requires buffering entire tx otherwise. Benefit: O(1) vs O(tx size). Risk: none. Validation: unit tests.

3. **Streaming tx buffer (existing, RISK).** `streamTxBuffer` holds all messages of a streaming tx until commit. Problem: large transactions (millions of rows) → OOM. Benefit: correctness (no partial publish of rolled-back tx). Risk: memory. Mitigation: specify a configurable max transaction size with hard failure or spill-to-disk (library gap); monitor tx size; alert on buffer depth. Validation: load test with 1M-row tx; measure RSS.

4. **Avoid per-event interfaces/maps.** Library decodes into `map[string]any`. Problem: allocation. Approach: in handler, avoid copying; build Kafka value bytes directly from `NewData`/`OldData` using a pooled `bytes.Buffer` or `json.Encoder` over a reusable buffer. Risk: data races if pooled buffers reused across goroutines (listener is single-threaded, so safe within listener; never share across goroutines). Validation: `-benchmem`.

5. **sync.Pool for encode buffers.** Approach: pool `*bytes.Buffer` (or pooled byte slices) in handler for JSON serialization. Benefit: reduced allocs. Risk: misuse leading to stale data; keep Get/Put balanced. Validation: bench.

6. **Bounded producer batch.** Already bounded by size+bytes. Problem: unbounded accumulates. Benefit: cap. Risk: too small → more Kafka requests. Validation: tune batch bytes (default 1MB) vs latency.

7. **Backpressure propagation (existing).** Synchronous listener + bounded channel + lock-held retry. Problem: without it, memory grows unbounded on Kafka outage. Benefit: bounded memory. Risk: throughput collapse during outage (acceptable). Validation: fault injection.

8. **GC tuning.** Set `GOMEMLIMIT` (e.g., 80% of container limit) and `GOGC` (default 100; consider 50 for lower latency at higher CPU). Measure. Risk: too aggressive → CPU. Validation: soak + gctrace.

9. **Minimize retained references.** Handler must not retain `*Message` or its maps beyond Produce; producer copies into its own slice (AddEvents appends messages[i] by value — kafka.Message is a struct with slices; the Value/Key bytes are shared references). Ensure handler doesn't keep references to pooled buffers after returning. Risk: use-after-free if pooling Value bytes. Validation: race detector + soak.

10. **Schema caching.** Relation cache in library keyed by OID; no extra work needed. Avoid re-decoding schema per event. Benefit: O(1). Risk: stale on DDL (lib updates on relation message). Validation: schema-change test.

11. **Efficient serialization.** Prefer direct byte encoding (e.g., pre-allocated JSON encoder) over `map[string]interface{}` reflection where possible. But library gives maps; handler serializes maps. Consider `encoding/json` with `SetEscapeHTML(false)` and reuse. Validation: bench.

12. **Avoid unbounded goroutines.** No per-event goroutines; use library's model. Risk: snapshot workers can multiply; cap worker count. Validation: goroutine count metric.

13. **Memory-aware backpressure.** Add container memory metric + alert; on high RSS, could reduce batch size / pause. Not in lib; optional enhancement. Risk: complexity. Defer.

14. **Large transaction handling.** Use proto v2 streaming (default) so messages arrive incrementally; but `streamTxBuffer` still accumulates until commit. Mitigation: monitor; if OOM risk, reduce transaction sizes at source (app-level batching) — operational guidance, not code. Validation: test.

15. **Zero-copy where practical.** The library copies WAL bytes into decoded structs; full zero-copy not feasible with pgoutput text decoding. Don't chase; measure first. Risk: premature optimization.

16. **Schema emission with bounded overhead (new).** Problem: downstream needs table schema for reconciliation, but emitting per row (Debezium includes schema in every record) is wasteful. Approach: maintain a `map[tableKey]columnSignature` in the emitter; on `*format.Relation` or first data event for a table, build a **Debezium Connect schema JSON** (`{type:"struct", fields:[{type,optional,field}], optional, name:"<db>.<schema>.<table>.Value", version}`) plus a small envelope `{schema, payload:{table, ...}}`, publish once to a dedicated schema topic; cache and skip if the column signature (names/types/nullability/PK) is unchanged. PG OID → Connect type via a static lookup table (no reflection); complete mapping table (or reference Debezium's TypeRegistry) with documented fallback to "string" and a type-fallback metric. Pooled `bytes.Buffer` for encoding. Risk: missed re-emit if signature not tracked — mitigate by re-emitting on any relation message; type mapping gaps for exotic types. Validation: schema message count == distinct tables (plus bumps); allocs/op benchmark.

---

## 9. Event flow and transaction processing

- Regular tx: Begin → DML (each buffered in `messageBuffer`, previous flushed) → Commit → last DML flushed with TransactionEndLSN. Visibility gate once per tx on first message.
- Streaming tx (proto v2): StreamStart → DML accumulated per-XID (including sub-xacts) → StreamStop → ... → StreamCommit → all flushed with commit LSN; StreamAbort → discard (whole or sub-xact).
- Non-tx logical messages: delivered immediately with xid/commitLSN 0; visibility gate skipped.
- Heartbeat table changes: delivered by the stream but detected as heartbeat in `processLoop` (`isHeartbeatMessage`), then acked and skipped before reaching the handler. Heartbeat events are therefore not delivered to the handler. Verified against library source (`pq/replication/stream.go`, `processLoop`).
- Snapshot events: delivered as `*format.Snapshot` → `NewSnapshotMessage` (SNAPSHOT type), LSN = snapshot LSN shared.

Ordering: single process, single stream → WAL order. Kafka guarantees ordering only within a partition (by key); cross-table/cross-partition global ordering is not guaranteed and downstream must not assume it.

---

## 10. Repository and code structure

Recommended layout (new project, module `DbzGO`):

```
DbzGO/
├── go.mod                          # go 1.25 (must match mandatory libraries; verified in Phase 1)
├── cmd/
│   └── cdc/
│       └── main.go                 # entrypoint: config load, app run, signals
├── internal/
│   ├── config/
│   │   ├── config.go               # AppConfig + embed CDC/Kafka configs
│   │   └── validate.go
│   ├── app/
│   │   └── app.go                  # lifecycle: init connector, run, shutdown
│   ├── handler/
│   │   ├── handler.go              # Handler implementation: Message -> []kafka.Message
│   │   ├── envelope.go             # optional Debezium-compatible envelope
│   │   └── headers.go              # LSN/XID headers for downstream dedup
│   ├── schema/
│   │   ├── emitter.go              # Debezium-format Connect schema emission
│   │   └── typemap.go              # PG OID -> Connect type mapping
│   ├── health/
│   │   └── health.go               # /health, /ready
│   ├── metrics/
│   │   └── custom.go               # app-level metrics (optional)
│   └── build/
│       └── version.go              # version/commit ldflags
├── deploy/
│   ├── Dockerfile
│   ├── docker-compose.yml
│   └── k8s/
│       ├── deployment.yaml
│       ├── service.yaml
│       ├── configmap.yaml
│       └── secret.yaml
├── benchmark/
│   └── (reuse/extend library harness)
├── integration_test/
│   └── (reuse library patterns)
└── README.md
```

**Suggested interfaces:**

```go
// internal/config
type AppConfig struct {
    ConfigFile string
    HealthPort int
    LogLevel   slog.Level
}

// internal/app
type Runner interface {
    Run(ctx context.Context) error
}

// internal/handler
type Shaper interface {
    Shape(m *kafkacdc.Message) []kafka.Message
}

// internal/schema
type Emitter interface {
    // EmitIfChanged builds a Debezium-format Connect schema record for the
    // table when its relation version changed or is unseen. Returns the kafka
    // messages to publish (empty if no change). Never called per row in the hot
    // path; invoked on relation messages or first sighting.
    EmitIfChanged(rel *format.Relation) []kafka.Message
    // TypeFor maps a PostgreSQL type OID to a Debezium/Connect type name.
    TypeFor(pgOID uint32) string
}
```

**Debezium schema record shape (target):**

```json
{
  "schema": {
    "type": "struct",
    "fields": [
      { "type": "int32", "optional": false, "field": "id" },
      { "type": "string", "optional": true,  "field": "name" }
    ],
    "optional": false,
    "name": "dbserver.public.users.Value",
    "version": 1
  },
  "payload": { "table": "public.users", "lsn": "0/1234ABCD" }
}
```

Keep abstractions minimal: one `Handler` func is enough; no plugin framework in MVP.

---

## 11. Observability design

### 11.1 Metrics (Prometheus)

Use library namespaces (already defined): `go_pq_cdc_*`. Add app-level `go_pq_cdc_kafka_*` if needed (producer metrics from kafka lib's `Metric`).

Key metrics (already provided by libs):
- Throughput: `go_pq_cdc_insert_total`, `update_total`, `delete_total`, `logical_message_total`.
- Latency: `go_pq_cdc_cdc_latency_current` (nanoseconds) and `go_pq_cdc_cdc_latency_current_milliseconds`; `go_pq_cdc_process_latency_current` and `..._milliseconds`.
- Slot: `slot_is_active`, `slot_current_lsn`, `slot_confirmed_flush_lsn`, `slot_retained_wal_size`, `slot_lag`.
- Snapshot: `snapshot_in_progress`, `total_tables`, `completed_tables`, `total_rows`, `duration_seconds`, chunks/workers.
- Visibility: `visibility_wait_duration_seconds`, `visibility_timeout_total`, `visibility_fail_open_total`, `visibility_replica_lag_bytes`, `visibility_replica_checks_total`.
- Kafka (from kafka lib Metric): bulk request latency, success/error op counters, process latency.
- Schema emitter: `cdc_schema_emissions_total` (counter), `cdc_schema_tables_tracked` (gauge), `cdc_schema_type_fallback_total` (counter).
- Observability wiring: register app-level metrics on the library's Prometheus registry via `SetMetricCollectors`; document shared-registry approach.

App-level (add):
- `cdc_kafka_producer_batch_size` (gauge), `cdc_kafka_producer_flush_duration_seconds` (histogram), `cdc_process_goroutines` (gauge), `cdc_process_rss_bytes` (gauge via process collector).

### 11.2 Labels
- `slot_name`, `host`, `topic` (for kafka metrics), `replica`, `result`.
- Avoid high-cardinality labels (no per-row, no per-XID). Table name only if bounded set; define the bounded-set threshold or default to no table label in app-level metrics.

### 11.3 Dashboards (Grafana groups)
1. CDC throughput & latency (events/s, p50/p95/p99, CDC latency).
2. Replication health (slot lag, retained WAL, activity).
3. Snapshot progress.
4. Kafka producer (batch size, flush latency, errors, retries).
5. Memory & GC (RSS, heap, alloc rate, GC pauses, goroutines).
6. Visibility guard.

### 11.4 Alerts
- Replication lag > 5 min (warning), > 15 min (critical).
- Slot retained WAL > 10 GB (warning), > 50 GB (critical).
- Memory growth: RSS increase > 20% over 1h (warning).
- Kafka delivery failures / retry storm: error counter increasing for 5 min.
- Stalled progress: no events for 10 min on active DB (warning) — tune.
- Connector crash / restart loop: restart count.
- Visibility guard timeouts increasing.
- Goroutine count anomaly.

### 11.5 Health endpoints
- `/health` (liveness): process alive.
- `/ready` (readiness): connector ready (readyCh received) and Kafka reachable.
- `/metrics`: Prometheus scrape.

---

## 12. Benchmarking methodology

### 12.1 Environment
- Fixed hardware: document CPU/RAM/disk/network. Use container resource limits (e.g., 2 CPU, 4 GiB) for comparability.
- PostgreSQL: version matrix (14, 15, 16, 17), tuned (shared_buffers, max_wal_senders, max_replication_slots, wal_level=logical).
- Kafka: 3-broker cluster, RF=3 (replication factor 3), or single broker for saturation tests (document).
- Debezium: same PG/Kafka, same hardware, same workload; use official container image; tune JVM heap (e.g., 1 GiB) and parallelism.
- Network: same host or documented latency.

### 12.2 Workloads
- W1: small frequent tx (1 row/tx, 10k tx/s) — INSERT-heavy.
- W2: batch tx (1000 rows/tx, 100 tx/s).
- W3: UPDATE-heavy (full row updates).
- W4: DELETE-heavy.
- W5: wide rows (100 columns, 10 KB payload).
- W6: multi-table (10 tables).
- W7: multi-instance (4 PG instances → 4 connectors).
- W8: Kafka saturation (max producer throughput).
- W9: Kafka unavailable (broker down 5 min) — recovery + WAL retention.
- W10: PG restart — recovery time + duplicates.
- W11: long-running tx (1 tx, 1M rows) — memory.
- W12: sustained high-volume 24h soak.

### 12.3 Metrics collected
Events/s, E2E latency p50/p95/p99/p99.9, RSS, heap inuse, alloc rate (allocs/op), GC CPU %, GC pause p99, CPU %, Kafka producer throughput, WAL lag (bytes/time), slot retained WAL, recovery time, duplicate count, missing count.

### 12.4 Methodology
- Warm-up 5 min; measure 15 min steady-state; 3 runs, report median + spread.
- Ramp-up: 1k → 5k → 10k → 25k → 50k → 100k eps until latency or memory degrades.
- Define "max sustainable throughput": highest rate where p99 latency ≤ target and RSS stable for 15 min.
- Failure injection: kill process mid-batch; measure recovery time and duplicates.
- Report format: markdown table + Grafana screenshots; store raw in `benchmark/results/`.

### 12.5 Validation of memory stability
- Soak 24h at 10k eps; RSS must not grow > 5% after first hour (excluding cache warmup). Use `GOMEMLIMIT`, capture heap profiles at 1h/6h/24h and compare via `pprof -base`.

---

## 13. Testing strategy

### 13.1 Unit tests
- Handler shaping, envelope, header attachment.
- Config validation.
- Topic routing (table→topic, partition parent).
- Pool/buffer correctness (no use-after-free) via race detector.

### 13.2 Integration tests (testcontainers)
- PG + Kafka containers; reuse library integration patterns.
- Cases: basic CRUD capture; transaction ordering; snapshot consistency; schema changes; large tx; PG restart; Kafka broker failure; crash/duplicate; graceful shutdown; backpressure; slot recovery; TOAST; tables w/o PK.

### 13.3 Contract tests
- Kafka message format (headers, key, value) stability.
- Consumer-side dedup contract: LSN/XID headers present.

### 13.4 Performance tests
- Benchmarks (`go test -bench -benchmem`) for handler encoding.
- Load tests per §12.

### 13.5 Fault injection
- Process kill (SIGKILL) mid-batch; verify no loss, duplicates ≤ 1 batch.
- Network partition PG/Kafka.
- Disk pressure (WAL retention).

### 13.6 Tools
- testcontainers-go (already used by kafka lib), testify, pgx, segmentio/kafka-go, Prometheus testutil, `pprof`, `go test -race`, `goleak` (optional).

---

## 14. Phased implementation roadmap

| Phase | Objectives | Key tasks | Deliverables | Acceptance |
|---|---|---|---|---|
| 1. Repo & tech assessment | Validate libs | Clone, build examples, run unit tests, read docs | Assessment notes | Examples run; tests pass |
| 2. Requirements & architecture | Freeze scope | Finalize this plan, NFR targets | This doc | Review sign-off |
| 3. Minimal CDC prototype | Stream PG→console | Wire go-pq-cdc, print events | Working prototype | CRUD events captured |
| 4. Kafka integration | Publish to Kafka | Wire kafka connector + handler + topic routing + schema emitter | Events + schema records in Kafka | E2E capture→Kafka + schema |
| 5. Checkpointing & recovery | Reliability | Crash tests, duplicate measurement, flush tuning | Recovery report | No loss; dup ≤ 1 batch |
| 6. Snapshot | Historical data | Enable snapshot, distributed workers, resume tests | Snapshot E2E | Consistent snapshot+stream |
| 7. Memory & perf optimization | Meet NFRs | Pooling, GC tuning, large-tx tests, profiling | Perf report | Targets met or revised |
| 8. Observability | Ops readiness | Metrics, dashboards, alerts, health | Dashboards | All metrics scraped |
| 9. Fault tolerance & hardening | Production-ready | Supervisor integration, panic recovery strategy, DLQ decision, runbooks | Hardening doc | Fault injection pass |
| 10. Benchmark vs Debezium | Prove hypothesis | Run §12 workloads, report | Benchmark report | Documented comparison |
| 11. Production deployment | Ship | Docker, K8s manifests, CI/CD, runbooks | Deployed staging | Staging soak 7 days |

**MVP (end of Phase 4):** stream + publish CRUD to Kafka, at-least-once, basic metrics, Docker. **Production (end of Phase 9):** snapshot, recovery validated, observability, hardening. **Future:** EOS (exactly-once semantics), schema registry, DDL events, DLQ, dynamic config.

---

## 15. Risks, trade-offs, open questions

| Risk | Impact | Mitigation / fallback |
|---|---|---|
| Unbounded `streamTxBuffer` on huge tx | OOM | Monitor; app-level tx sizing; consider spill-to-disk if needed (gap in lib) |
| Panic-based recovery (corrupted conn, visibility failure) | process restart; possible restart loop on poison | supervisor with backoff; add skip/DLQ for poison (future) |
| `segmentio/kafka-go` throughput ceiling | may not meet target | benchmark; fallback to `confluent-kafka-go` (librdkafka) producer wrapper |
| No schema registry / Avro | downstream schema evolution manual | handler serializes own format; add registry later if needed |
| No DDL events | schema changes invisible | relation cache handles column changes for decoding; emit manual if needed |
| No Kafka transactions → EOS (exactly-once semantics) impossible | duplicates | idempotent consumers / dedup store |
| Fixed channel size 1000 | throughput ceiling | tune via lib fork if needed (avoid) |
| Go version mismatch (project go.mod must be 1.25 to match libs) | build issues | set `go 1.25` in go.mod; add CI toolchain-version assertion (resolved) |
| High-cardinality metrics | Prometheus blowup | avoid per-row/table labels; document |
| Schema emission overhead | per-row emit would kill throughput | cache + emit only on first sighting/relation bump; O(tables) not O(rows) |
| Slot WAL retention on slow consumer | disk exhaustion | backpressure + alerts; tune |
| Visibility guard fail-closed | availability vs correctness | choose failMode per deployment; default closed |
| `isFatalError` classification | may panic on transient unknown errors | review classification; add retry for more errors |
| Snapshot distributed coordination | requires DB metadata table privileges | grant permissions; document |

**Open questions (each must be assigned an owner and a resolution phase before Phase 4):**
1. Do we need Debezium-compatible envelope format for downstream consumers? (affects handler)
2. Is 10k/50k/100k eps target realistic for our hardware? (benchmark)
3. Do we need Avro + Schema Registry? (cost/benefit)
4. Is proto v2 (streaming) required, or v1 sufficient for our PG versions?
5. Should we fork libs to tune channel size / add spill-to-disk, or contribute upstream?
6. Multi-tenant: one process per DB vs. a supervisor managing N connectors in one process?
7. Do we need DLQ now or can consumers handle poison?

---

## 16. Open technical decisions (must resolve early)
1. Kafka client library: keep segmentio vs. librdkafka (benchmark Phase 10).
2. Serialization format: JSON vs. Avro (handler-level; decide based on downstream).
3. Debezium envelope compatibility: yes/no.
4. `GOGC`/`GOMEMLIMIT` values (after profiling).
5. Fail mode for visibility guard (closed default).
6. Snapshot mode default (initial vs never) per deployment.

---

## 17. Initial MVP definition and acceptance criteria

**MVP = Phase 4 deliverable.**
- Scope: single PG DB, stream CRUD → Kafka, at-least-once, topic routing, JSON values, basic Prometheus metrics, Docker image, graceful shutdown.
- Acceptance:
  - [ ] All INSERT/UPDATE/DELETE on configured tables appear in Kafka within 1s p99 at 1k eps.
  - [ ] No event loss on normal operation (reconciliation test).
  - [ ] Crash recovery: restart process, no loss, duplicates ≤ 1 batch (2000).
  - [ ] Memory RSS ≤ 256 MiB at 1k eps for 1h.
  - [ ] `/metrics` exposes all library metrics; `/health` and `/ready` work.
  - [ ] (Optional, config-gated, Phase 4+) Debezium-format Connect schema record emitted once per table to the schema topic; count scales with tables, not rows. Not a hard MVP acceptance criterion.
  - [ ] Docker image builds and runs with config mount.
  - [ ] Graceful shutdown drains in-flight batch within 30s.

---

## 18. Final: recommended architecture (one concise summary)

A single Go process per PostgreSQL database wraps `go-pq-cdc` (logical replication engine with chunked distributed snapshots, visibility guard, heartbeat WAL protection, Prometheus metrics) and `go-pq-cdc-kafka` (batching Kafka producer with indefinite retry and topic routing). The process streams pgoutput events, shapes them via a pluggable `Handler`, publishes to Kafka (including a low-overhead per-table schema record on first sighting / relation version bump to a dedicated schema topic), and only acknowledges the PostgreSQL replication position after a successful Kafka write — yielding at-least-once delivery with bounded memory (backpressure via a 1000-event channel and lock-held producer retries) and crash recovery via the replication slot's `confirmed_flush_lsn`. Horizontal scale is one process per database; distributed snapshot parallelism is provided by the library. Schema registry, full DDL events, EOS (exactly-once semantics), and DLQ are explicitly out of MVP scope.

## 19. Most critical technical decisions to validate early
1. Crash-recovery duplicate rate and recovery time (slot semantics) — Phase 5.
2. Memory stability under large streaming transactions (`streamTxBuffer`) — Phase 7.
3. Throughput ceiling of segmentio/kafka-go vs. target and librdkafka fallback — Phase 10.
4. Whether Debezium features (schema-change events, Avro, SMTs (Single Message Transforms), outbox) are required by downstream — Phase 2/4.

## 20. First concrete implementation milestone
**Phase 1–3 (2 weeks):** stand up a runnable prototype that captures INSERT/UPDATE/DELETE from a local PostgreSQL (Docker) and prints them (then publishes to a local Kafka) using the two libraries' examples as the starting point, with a minimal config file and Docker Compose. Validate build, config validation, and basic event capture end-to-end before any optimization.

## 21. Prioritized next engineering tasks
1. Create repo skeleton (§10) and module; set `go 1.25` in go.mod (must match mandatory libraries); add CI toolchain-version assertion.
2. Add Docker Compose for PG (logical replication enabled) + Kafka (KRaft (Kafka Raft consensus)) for dev.
3. Implement `internal/config` wrapping both library configs + validation.
4. Implement `internal/app` wiring connector + handler + signals.
5. Implement a minimal `Handler` (JSON envelope + LSN/XID headers) and topic routing.
6. Implement `internal/schema.Emitter` (Debezium Connect schema JSON, cached, relation-driven, low overhead) publishing to a dedicated schema topic, plus `typemap.go`.
7. Add `/health`, `/ready`, `/metrics` (library already serves metrics; ensure exposed).
8. Write integration test: CRUD → Kafka round-trip.
9. Add crash-recovery test harness and measure duplicates.
10. Set up Prometheus + Grafana (reuse library dashboards).
11. Establish benchmark baseline (reuse `benchmark/` harness).

---

## 23. Alternatives considered

- **Debezium (rejected):** broad feature set but JVM memory/CPU cost and operational complexity; we benchmark against it rather than adopt it.
- **Multi-DB per process (rejected):** shared failure domain and higher complexity; one process per database keeps failure domains isolated and matches library design.
- **librdkafka producer (deferred):** evaluate in Phase 10 benchmark; default to segmentio/kafka-go unless throughput ceiling is hit.
- **Avro / Schema Registry (deferred):** handler can produce any bytes; add registry only if downstream requires it.
- **Kafka transactions / exactly-once (out of scope):** not supported by the selected libraries; at-least-once with idempotent consumers instead.
- **Forking the libraries (rejected):** stay on upstream to receive fixes; contribute improvements upstream if needed.
- **Schema emission in MVP (contested):** kept as an optional, config-gated Phase-4+ feature rather than a hard MVP acceptance criterion (see Issue 5).

---

## 22. Source citations (research)
- `Trendyol/go-pq-cdc` (cloned): `connector.go`, `pq/replication/stream.go`, `config/config.go`, `internal/metric/metric.go`, `docs/PROTO_VERSION_SUPPORT.md`, `docs/SNAPSHOT_FEATURE.md`, `docs/visibility-gate-design.md`, `docs/replica-guard-design.md`, `README.md`.
- `Trendyol/go-pq-cdc-kafka` (cloned): `connector.go`, `message.go`, `handler.go`, `config/config.go`, `kafka/producer/producer.go`, `kafka/producer/producer_batch.go`, `kafka/client.go`, `kafka/reponse_handler.go`.
- PostgreSQL logical replication protocol: pgoutput, START_REPLICATION, confirmed_flush_lsn (referenced in library comments).
- Kafka: segmentio/kafka-go Writer semantics (used by library).

*Facts above are drawn from source; assumptions and recommendations are labeled as such in §15–§16.*

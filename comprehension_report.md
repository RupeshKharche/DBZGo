# Comprehension Report — cdc-plan.md

## What this proposes

This document proposes building a PostgreSQL change-data-capture (CDC) platform in Go as a thin wrapper around two existing libraries—`Trendyol/go-pq-cdc` (the CDC engine) and `Trendyol/go-pq-cdc-kafka` (the Kafka sink)—rather than implementing CDC from scratch. The wrapper covers configuration, an event-shaping handler, topic routing, observability, deployment, and a benchmark harness, with one connector process per PostgreSQL database and horizontal scale via additional processes. Delivery is at-least-once end-to-end: the producer retries each batch until it succeeds and only then advances the replication slot's confirmed LSN, so duplicates after crash/recovery are expected and must be handled downstream. A new requirement is added on top of the libraries: emit each table's column schema once, in Debezium's Connect schema JSON format, to a dedicated schema topic (on first sighting or relation version bump) instead of including schema in every data record. Measurable targets include RSS ≤ 256 MiB at 10k events/s, ≥ 50k events/s throughput, p99 latency ≤ 500 ms, and crash recovery within 30 s.

## How the existing system works, per this document

Per the document, `go-pq-cdc` runs a logical-replication stream via two goroutines (sink decodes WAL/pgoutput into messages; process delivers them to a synchronous `ListenerFunc`) with a bounded 1000-event channel between them, a one-message look-ahead for LSN rewriting, an unbounded per-transaction buffer for proto v2 streaming transactions, a visibility guard, chunked distributed snapshots, and a heartbeat for WAL protection. `go-pq-cdc-kafka` wraps that connector and a `segmentio/kafka-go` writer: its listener converts `format.*` into messages, applies the user `Handler` to produce `[]kafka.Message`, routes topics, and the `Batch` accumulator flushes on size/bytes/ticker, retrying indefinitely with backoff and calling `Ack()` only after a successful Kafka write. Checkpointing couples the two: `ctx.Ack()` updates an in-memory confirmed LSN that is flushed to PostgreSQL via standby status updates, so on crash the slot's `confirmed_flush_lsn` determines the replay start point. Backpressure propagates synchronously from a failed Kafka flush back through the listener and the bounded channel to PostgreSQL, retaining WAL without data loss.

## Findings

1. **Major** — §10 / §15 (Risk table) / §21 task 1 — Go version inconsistency: the doc says "go 1.25+ (align with libs)" and task 1 says "align Go version to 1.25", but the risk table says "project go.mod 1.27 vs libs 1.25". A fresh reader cannot tell which Go version the project actually uses or should target.

2. **Major** — §4.1, §6.6 — "timescaleDB" / "timescale sync goroutine" is listed as a component of the connector (and as a goroutine) with no explanation of what TimescaleDB is doing in a CDC connector or what enables it.

3. **Major** — §5.2, §6.3 — "TableTopicMapping" and "partition table parent resolution" are used as the topic-routing mechanism but are never defined; a reader cannot tell how table→topic mapping is configured.

4. **Major** — §6.4, §7.1 — "lastAckCtx" is referenced as the object whose `Ack()` is called after a Kafka write, but it is never defined; the checkpoint coupling point is underspecified.

5. **Major** — §11.5 — "/ready" readiness is defined as "connector ready (readyCh received) and Kafka reachable", but `readyCh` is never defined or explained.

6. **Major** — §5.1 — "activity checker" is listed under slot/publication management without definition; its behavior and trigger are unclear.

7. **Major** — §9 — Heartbeat handling is written as an unresolved self-correction ("Let me recheck: in processLoop, if isHeartbeatMessage, ack and continue... Yes, heartbeat events are not delivered to handler"), leaving the final delivery behavior ambiguous in a spec document.

8. **Major** — §6.9 vs §10 — Handler type name is inconsistent: `*cdc.Message` in §6.9 vs `*kafkacdc.Message` in the §10 `Shaper` interface; a reader cannot tell whether these are the same type.

9. **Major** — §6.1 / §6.6 — Snapshot worker model is ambiguous: §6.1 describes horizontal scale as separate processes, while §6.6 says "coordinator + N workers (configurable workers via instance count)", without clarifying whether workers are in-process goroutines or separate processes.

10. **Major** — §7.1 — The filtered-out-events paragraph ("the kafka lib acks immediately after checking pending messages... partial-tx risk... the ack advances per last chunk's LSN, consistent") is convoluted and asserts consistency without explaining the partial-transaction scenario.

11. **Nit** — §3, §14 — "SMTs" (Single Message Transforms) is used as an acronym without expansion.

12. **Nit** — §3, §7.3, §14 — "EOS" (exactly-once semantics) is used as an acronym without expansion.

13. **Nit** — §6.5, §6.7 — Internal helper names (`LoadJob`, `newMessage`, `isFatalError`, `processLoop`, `ListenerContext`) are referenced without definition.

14. **Nit** — §6.5 — "slot.Create (idempotent-ish; slot exists)" uses the vague "idempotent-ish" without clarifying partial-failure/retry behavior.

15. **Nit** — §5.3 — "Slot cleanup: manual / resnapshot cleanup" is ambiguous about what triggers resnapshot cleanup.

16. **Nit** — §12.1 — "RF=3" and "KRaft" are used without expansion (replication factor; Kafka Raft consensus).

17. **Nit** — §8 item 3 — "max_tx_size" is mentioned as a mitigation but is not defined as a configuration knob.

18. **Nit** — §11.1 — Metric name `go_pq_cdc_cdc_latency_current(_milliseconds)` uses an optional-looking `_milliseconds` suffix in parentheses, leaving the actual metric name ambiguous.

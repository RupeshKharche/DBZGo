# Zoom-Out Review Report

**Target:** `D:\Study\Projects\GoPractice\DbzGO\cdc-plan.md` (full file, 767 lines)
**Standard:** `egmctx/standards/zoom-out-standard.md`
**Persona:** Skeptical Architect (Zoom Out)

## Reviewer Status

| Reviewer | Status |
| --- | --- |
| egm-zoom-out | completed |

## Context Sufficiency

Objective and motivation are clearly stated (§1, §2): build a low-memory, high-throughput PostgreSQL CDC platform as a thin wrapper over `go-pq-cdc` + `go-pq-cdc-kafka`, at-least-once, benchmarked against Debezium. Context is sufficient; no blocker on prerequisite.

## Codebase Reuse Check

The repository contains no Go source (only `go.mod`, module `DbzGO`, Go 1.27). All "reuse" in the plan is of the two external libraries, which the plan describes in detail (§4). No internal reuse candidates exist yet. One concrete reuse opportunity identified: the library already runs an HTTP/metrics server in Normal mode (§4.1), so health endpoints should reuse it rather than add a new server/package (see M7).

## Prioritized Findings (Blockers -> Major -> Nits)

### M1 — Schema emission subsystem is speculative scope creep in MVP - Severity: Major
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** §2 Out of scope (line ~41); §5.1 (lines ~147-148); §6.3 (line ~261); §8 item 16 (line ~428); §10 `internal/schema` (lines ~464-466); §11.1 (line ~555); §17 acceptance (line ~727)
* **Discrepancy Description:** The document defers "Full DDL/schema-change events" and "Schema Registry / Avro" (§2), yet pulls in a compact Debezium-format Connect schema emitter as an MVP requirement: a new `internal/schema` package (`emitter.go`, `typemap.go`), a dedicated schema topic, PG-OID→Connect type mapping, caching, pooled buffers, and three new metrics. This is a non-trivial subsystem bolted onto a "thin wrapper," and §17 makes it an MVP acceptance criterion.
* **Rationale & Recommendation:** YAGNI — downstream consumers can read PG catalogs or use Debezium if they need schemas. Move schema emission to a post-MVP optional feature (or a separate phase); remove it from §2's "in scope" implication, §5.1 requirements, §10 layout, §11.1 metrics, and §17 acceptance. Keep only the relation-cache update already provided by the library.

### M2 — Interface/abstraction proliferation contradicts "one Handler func is enough" - Severity: Major
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** §6.9 (lines ~313-343); §10 suggested interfaces (lines ~488-518)
* **Discrepancy Description:** §10 states "Keep abstractions minimal: one `Handler` func is enough; no plugin framework in MVP," but then defines `App`, `Runner`, `Shaper`, and `Emitter` interfaces plus concrete types. These are single-implementation abstractions with no stated need.
* **Rationale & Recommendation:** Delete `Shaper`/`Runner`/`App` interfaces; keep concrete `App`/`Runner` structs and the library's `Handler` func as the boundary. Retain `Emitter` only if M1's schema feature survives.

### M3 — Over-fragmented package layout for a thin wrapper - Severity: Major
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** §10 repository layout (lines ~444-486)
* **Discrepancy Description:** The layout proposes 7 `internal/` packages (`config`, `app`, `handler`, `schema`, `health`, `metrics`, `build`) plus `deploy/`, `benchmark/`, `integration_test/` for a wrapper whose stated job is config + handler + routing + wiring.
* **Rationale & Recommendation:** Consolidate to `internal/{config,app,handler,health}` for MVP. Defer `schema`, `metrics/custom.go`, and `build/version.go` (use ldflags directly) until needed. K8s manifests and Grafana dashboards (§11) should be optional templates, not MVP deliverables.

### M4 — Altitude drop: implementation weeds in architecture sections - Severity: Major
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** §6.4-§6.9 (lines ~265-345); §8 (lines ~394-430); §9 (lines ~432-442)
* **Discrepancy Description:** High-level architecture sections enumerate mutex names (`connMu`, `mu`, `flushLock`), channel sizes (1000), goroutine counts, buffer tables, and pooling tactics. This is implementation-level detail that obscures interfaces, data flow, and component boundaries.
* **Rationale & Recommendation:** Keep §6.2 diagram, §6.3 component table, and §6.9 interfaces/data contracts at architecture level. Move detailed concurrency/buffering/optimization notes (§6.4-§6.8, §8, §9) to an implementation-notes appendix or defer to code. Retain only the unbounded `streamTxBuffer` risk callout (it is a real, unresolved memory risk).

### M5 — Premature optimization catalog before profiling - Severity: Major
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** §8 items 4,5,9,11,13,15 (lines ~404-427); §5.4 targets (lines ~186-203)
* **Discrepancy Description:** §8 proposes `sync.Pool` for encode buffers, pooled byte slices, GC tuning (`GOGC`/`GOMEMLIMIT`), memory-aware backpressure, and zero-copy pursuit before any benchmark exists. The standard rejects complexity before bottlenecks are proven; item 15 even admits "don't chase."
* **Rationale & Recommendation:** MVP keeps only existing library mechanisms (bounded channel 1000, one-message look-ahead, backpressure). Defer pooling, GC tuning, and memory-aware backpressure until §12 data exists; then add with measured justification.

### M6 — Deployment/observability/benchmark scope too heavy for MVP - Severity: Major
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** §2 in scope (lines ~30-47); §11 dashboards/alerts (lines ~564-581); §12 workloads/matrix (lines ~592-610)
* **Discrepancy Description:** MVP includes Kubernetes manifests, 6 Grafana dashboards, alert sets, a 12-workload benchmark matrix across PG 14-17, and a Debezium parity comparison — large effort for validating a thin wrapper.
* **Rationale & Recommendation:** MVP = Docker image + basic Prometheus metrics + a small smoke load test. Defer K8s manifests, dashboards/alerts, full benchmark matrix, and Debezium comparison to post-MVP. Keep §12 workloads W1/W2/W9/W10/W11/W12 as the minimum validation set.

### M7 — Reuse the library's existing HTTP/metrics server - Severity: Major
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** §4.1 (line ~98); §6.3 (line ~263); §10 `internal/health` (lines ~467-468); §11.5 (lines ~582-586)
* **Discrepancy Description:** §4.1 states Normal mode sets up an HTTP/metrics server, yet §10 proposes a separate `internal/health` package and §11.5 lists endpoints as if a new server is needed.
* **Rationale & Recommendation:** Register `/health` and `/ready` on the library's existing mux/server instead of adding a new package/server. Keeps one HTTP surface and avoids duplicate serving.

### M8 — Project alignment unverifiable (no root documentation) - Severity: Major
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** repository root (no `README.md`/`context.md`; only `go.mod` and `cdc-plan.md`)
* **Discrepancy Description:** The zoom-out standard requires design alignment with high-level goals/philosophy in root documentation. The repository has none, so alignment cannot be verified from the plan alone.
* **Rationale & Recommendation:** Add a minimal `README.md` (or `context.md`) capturing project goals, non-goals, and architectural philosophy; reference it from the plan. Until then, mark alignment as unverified.

## Nits

### N1 — Heartbeat delivery ambiguity - Severity: Nit
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** §9 (line ~437)
* **Discrepancy Description:** §9 contains "Let me recheck" about whether heartbeat events reach the handler, leaving a correctness ambiguity in a finalized blueprint.
* **Rationale & Recommendation:** Resolve from library source before implementation; document the definitive behavior in one sentence.

### N2 — Duplicate large-transaction handling entries - Severity: Nit
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** §8 items 3 and 14 (lines ~402, ~424)
* **Discrepancy Description:** Two §8 items address the same large-tx memory risk.
* **Rationale & Recommendation:** Merge into one item; keep the mitigation (monitor tx size; reduce tx sizes at source).

### N3 — Speculative `envelope.go` scaffolding - Severity: Nit
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** §10 `internal/handler/envelope.go` (line ~462); §15 open question 1 (line ~697)
* **Discrepancy Description:** An optional Debezium-compatible envelope file is planned while the compatibility decision (§15 Q1) is still open.
* **Rationale & Recommendation:** Do not create the file until the open question is resolved; decide in Phase 2.

### N4 — Speculative `custom.go` and `version.go` - Severity: Nit
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** §10 `internal/metrics/custom.go`, `internal/build/version.go` (lines ~470-472)
* **Discrepancy Description:** Optional app-level metrics and a build-version package are scaffolded without concrete need.
* **Rationale & Recommendation:** Defer; use ldflags for version and library metrics only until a concrete metric is required.

### N5 — Go version alignment - Severity: Nit
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** `go.mod` (line 3); §15 (line ~688); §21 (line ~747)
* **Discrepancy Description:** `go.mod` declares Go 1.27 while libraries require 1.25; the plan already tracks aligning to 1.25.
* **Rationale & Recommendation:** Align `go.mod` to `go 1.25` in Phase 1 (as §21 task 1 states) and verify 1.27 compatibility is not needed.

### N6 — Redundant app-level metrics - Severity: Nit
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** §11.1 app-level list (line ~558)
* **Discrepancy Description:** `cdc_process_rss_bytes` and `cdc_process_goroutines` duplicate Prometheus process collector output.
* **Rationale & Recommendation:** Drop duplicates; keep only metrics not already provided by libraries/collectors.

### N7 — Deferred item left in optimization list - Severity: Nit
* **Reviewer Lens:** egm-zoom-out
* **Affected Scope:** §8 item 13 (line ~422)
* **Discrepancy Description:** "Memory-aware backpressure" is explicitly deferred but still listed among active optimizations.
* **Rationale & Recommendation:** Move to a "Future enhancements" note or remove to avoid confusion.

## Summary

- Blockers: 0
- Major: 8
- Nits: 7

Primary theme: the plan describes a "thin wrapper" but MVP scope and abstraction surface (schema emitter, interface set, package count, observability, benchmark matrix, pooling/GC tuning) exceed that, and architecture sections drop into implementation weeds. Recommend cutting schema emission, interface/package proliferation, premature optimizations, and heavy deployment/benchmark scope from MVP, reusing the library's HTTP server, and adding a root README for alignment verification.

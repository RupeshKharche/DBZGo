# Intermediate Zoom-Out Review Report

**Target:** `D:\Study\Projects\GoPractice\DbzGO\cdc-plan.md` (full file, 767 lines)
**Standard:** `egmctx/standards/zoom-out-standard.md`
**Persona:** Skeptical Architect (Zoom Out) — Step 8 (Intermediate)
**Prior context reviewed:** `zoom_out_report.md`, `critic_report.md`. `comprehension_report.md` was not present in the workspace; prior context is limited to the two reports above.

## Reviewer Status

| Reviewer | Status |
| --- | --- |
| egm-zoom-out (intermediate) | completed |

## Context Sufficiency

Unchanged from initial review: objective and motivation are clearly stated (§1, §2); context is sufficient. No blocker on prerequisite.

## Codebase Reuse Check

Repository still contains no Go source (only `go.mod`, module `DbzGO`, Go 1.27) and no README/context doc. All "reuse" remains the two external libraries (§4). No internal reuse candidates exist. One reuse opportunity still stands: the library already runs an HTTP/metrics server in Normal mode (§4.1), so health endpoints should reuse it rather than add a new package (prior M7, still unaddressed). The library's relation cache already updates on DDL (§4.1), which makes the new schema-emission subsystem (below) a reimplementation of capability the library already provides.

## Architecture Assessment: Improved or Regressed?

**Verdict: modestly regressed in simplicity; core data flow unchanged.**

- The core architecture (single process per database, at-least-once, bounded 1000-event channel, lock-held producer retries, slot-based checkpointing, distributed snapshot) is unchanged and remains sound (§6.1–§6.8).
- The only substantive additions since the initial zoom-out are schema-related: "compact per-table Debezium-format schema emission" is now carved into §2 in-scope, §3, §5.1, §6.3 (new "Schema metadata" component row), §8 item 16, §10 (`internal/schema` package, `Emitter` interface, `typemap.go`, a JSON schema-record shape), §11.1 (three new metrics), and §17 (MVP acceptance criterion). This adds a component, a dedicated topic, a type-mapping table, version tracking, and a test burden to a wrapper whose stated job is config + handler + routing + wiring.
- No prior simplification recommendation (M2–M8) appears to have been addressed; the document's abstraction surface, package count, premature-optimization catalog, heavy deployment/observability/benchmark scope, and missing root documentation are unchanged. Net: complexity grew (schema subsystem) while none of the previously flagged complexity was removed.

## Prior Findings Status (from `zoom_out_report.md`)

| Prior ID | Topic | Status |
| --- | --- | --- |
| M1 | Schema emission scope creep | **Worsened** — now an MVP acceptance criterion (§17) with added metrics/layout/interface |
| M2 | Interface/abstraction proliferation | Unaddressed |
| M3 | Over-fragmented package layout | Unaddressed |
| M4 | Altitude drops / implementation weeds | Unaddressed; deepened by §8.16 and §10 schema detail |
| M5 | Premature optimization catalog | Unaddressed |
| M6 | Heavy deployment/observability/benchmark scope | Unaddressed; schema metrics/dashboards added (§11.1) |
| M7 | Reuse library HTTP/metrics server | Unaddressed |
| M8 | Missing root documentation | Unaddressed |
| N1 | Heartbeat delivery ambiguity | Unaddressed (still "Let me recheck", §9) |
| N2 | Duplicate large-tx handling entries | Unaddressed |
| N3 | Speculative `envelope.go` scaffolding | Unaddressed |
| N4 | Speculative `custom.go` / `version.go` | Unaddressed |
| N5 | Go version alignment | Unaddressed (§10 says 1.25, §15 says 1.27, `go.mod` says 1.27) |
| N6 | Redundant app-level metrics | Unaddressed |
| N7 | Deferred item left in optimization list | Unaddressed |

## Prioritized Findings (Blockers -> Major -> Nits)

### IZ1 — Schema emission subsystem is speculative scope creep, now entrenched - Severity: Major
* **Reviewer Lens:** `egm-zoom-out`
* **Affected Scope:** §2 (lines ~39-44); §3 (line ~71); §5.1 (lines ~147-148); §6.3 (line ~261); §8 item 16 (line ~428); §10 `internal/schema` (lines ~464-466, ~488-536); §11.1 (line ~555); §17 (line ~727)
* **Simplicity Rationale:** The document defers "Full DDL/schema-change events" and "Schema Registry / Avro" (§2), yet pulls in a compact Debezium-format Connect schema emitter as an MVP requirement: a new package (`emitter.go`, `typemap.go`), a dedicated schema topic, PG-OID→Connect type mapping, caching, pooled buffers, three new metrics, and an acceptance gate. This is a non-trivial subsystem bolted onto a "thin wrapper," and §17 makes it an MVP acceptance criterion.
* **Rationale & Recommendation:** YAGNI — downstream consumers can read PG catalogs or use Debezium if they need schemas; the library already updates its relation cache on DDL. Move schema emission to a post-MVP optional feature/phase; remove it from §2 in-scope implication, §5.1 requirements, §6.3 component table, §8, §10 layout, §11.1 metrics, and §17 acceptance. Keep only the relation-cache update already provided by the library.

### IZ2 — Debezium-format Connect schema alignment adds bespoke type mapping and version tracking - Severity: Major
* **Reviewer Lens:** `egm-zoom-out`
* **Affected Scope:** §5.1 (line ~148); §8 item 16 (line ~428); §10 `Emitter` interface and JSON shape (lines ~509-536); §11.1 (line ~555)
* **Simplicity Rationale:** Aligning to Debezium's Connect schema JSON (`{type, fields:[...], optional, name, version}`) requires a hand-maintained PG-OID→Connect type table (`typemap.go`) with a "string" fallback for exotic types and relation-version tracking to decide re-emission. This reinvents Debezium's schema machinery without Schema Registry, adding a maintenance surface and undefined downstream impact for fallback types.
* **Rationale & Recommendation:** If schema emission survives (see IZ1), document the fallback contract explicitly, define what counts as a "relation version bump" in library terms, and add a test asserting schema message count == distinct tables (+ bumps). Otherwise drop the alignment entirely.

### IZ3 — Scope contradiction: deferred "full DDL/schema-change events" vs. in-scope "compact schema emission" - Severity: Major
* **Reviewer Lens:** `egm-zoom-out`
* **Affected Scope:** §2 Out of scope (lines ~39-47); §2 In scope (line ~42); §3 (line ~71)
* **Simplicity Rationale:** §2 explicitly defers "Full DDL/schema-change events" and "Schema Registry / Avro", yet the same section carves in "Compact per-table Debezium-format schema emission is in scope (see §5.1, §6.3, §8, §10)." The distinction between "compact schema emission" and "schema-change events" is not justified for a thin wrapper and creates contradictory scope that an implementer cannot resolve.
* **Rationale & Recommendation:** Pick one: either schema emission is out of scope (recommended) or the deferred-items list is rewritten to describe exactly which schema capabilities are excluded. Remove the parenthetical cross-references that treat it as settled.

### IZ4 — Schema emitter on the hot path (first sighting) and a second topic - Severity: Major
* **Reviewer Lens:** `egm-zoom-out`
* **Affected Scope:** §6.3 (line ~261); §8 item 16 (line ~428); §10 `Emitter.EmitIfChanged` (lines ~510-514)
* **Simplicity Rationale:** "On first sighting" means the first data event for each table triggers schema build + publish to a dedicated schema topic, adding first-row latency and a second publish path; the cached-skip path depends on relation-version tracking that is not specified for invalidation. This complicates the otherwise single-topic, single-path data flow.
* **Rationale & Recommendation:** If retained, specify cache invalidation/version detection precisely and measure first-row latency impact; otherwise defer. Keep the hot path to one topic and one publish call per event.

### IZ5 — Schema acceptance criterion is not machine-verifiable as stated - Severity: Major
* **Reviewer Lens:** `egm-zoom-out`
* **Affected Scope:** §17 (line ~727)
* **Simplicity Rationale:** The acceptance item requires "JSON validates against Debezium's schema shape," but no canonical schema definition is referenced and Debezium's Connect schema is not a single JSON Schema artifact. This is an untestable gate that will either be skipped or implemented ad hoc.
* **Rationale & Recommendation:** Replace with a concrete, checkable assertion (e.g., schema message count == distinct tables [+ bumps], and a fixed example payload matching §10's JSON shape) or remove the criterion with the feature.

### IZ6 — Interface/abstraction proliferation contradicts stated minimalism - Severity: Major (carried M2)
* **Reviewer Lens:** `egm-zoom-out`
* **Affected Scope:** §6.9 (lines ~313-343); §10 suggested interfaces (lines ~488-518)
* **Simplicity Rationale:** §10 states "one `Handler` func is enough; no plugin framework in MVP," yet defines `App`, `Runner`, `Shaper`, and `Emitter` interfaces plus concrete types — single-implementation abstractions with no stated need.
* **Rationale & Recommendation:** Delete `Shaper`/`Runner`/`App` interfaces; keep concrete structs and the library's `Handler` func as the boundary. Retain `Emitter` only if IZ1's schema feature survives.

### IZ7 — Over-fragmented package layout for a thin wrapper - Severity: Major (carried M3)
* **Reviewer Lens:** `egm-zoom-out`
* **Affected Scope:** §10 repository layout (lines ~444-486)
* **Simplicity Rationale:** Seven `internal/` packages (`config`, `app`, `handler`, `schema`, `health`, `metrics`, `build`) plus `deploy/`, `benchmark/`, `integration_test/` for a wrapper whose job is config + handler + routing + wiring.
* **Rationale & Recommendation:** Consolidate to `internal/{config,app,handler,health}` for MVP. Defer `schema`, `metrics/custom.go`, and `build/version.go` (use ldflags directly). K8s manifests and dashboards should be optional templates.

### IZ8 — Altitude drops: implementation weeds in architecture sections - Severity: Major (carried M4)
* **Reviewer Lens:** `egm-zoom-out`
* **Affected Scope:** §6.4-§6.9 (lines ~265-345); §8 (lines ~394-430); §9 (lines ~432-442)
* **Simplicity Rationale:** High-level sections enumerate mutex names (`connMu`, `mu`, `flushLock`), channel sizes, goroutine counts, buffer tables, and pooling tactics, obscuring interfaces, data flow, and component boundaries.
* **Rationale & Recommendation:** Keep §6.2 diagram, §6.3 component table, and §6.9 interfaces/data contracts. Move detailed concurrency/buffering/optimization notes (§6.4-§6.8, §8, §9) to an implementation-notes appendix or defer to code. Retain only the unbounded `streamTxBuffer` risk callout.

### IZ9 — Premature optimization catalog before profiling - Severity: Major (carried M5)
* **Reviewer Lens:** `egm-zoom-out`
* **Affected Scope:** §8 items 4,5,9,11,13,15 (lines ~404-427); §5.4 (lines ~186-203)
* **Simplicity Rationale:** §8 proposes `sync.Pool` for encode buffers, pooled byte slices, GC tuning (`GOGC`/`GOMEMLIMIT`), memory-aware backpressure, and zero-copy pursuit before any benchmark exists. Item 15 even admits "don't chase."
* **Rationale & Recommendation:** MVP keeps only existing library mechanisms (bounded channel 1000, one-message look-ahead, backpressure). Defer pooling, GC tuning, and memory-aware backpressure until §12 data exists.

### IZ10 — Deployment/observability/benchmark scope too heavy for MVP - Severity: Major (carried M6)
* **Reviewer Lens:** `egm-zoom-out`
* **Affected Scope:** §2 in scope (lines ~30-47); §11 dashboards/alerts (lines ~564-581); §12 workloads/matrix (lines ~592-610)
* **Simplicity Rationale:** MVP includes K8s manifests, 6 Grafana dashboards, alert sets, a 12-workload benchmark matrix across PG 14-17, and a Debezium parity comparison — large effort for validating a thin wrapper.
* **Rationale & Recommendation:** MVP = Docker image + basic Prometheus metrics + a small smoke load test. Defer K8s manifests, dashboards/alerts, full benchmark matrix, and Debezium comparison to post-MVP. Keep §12 workloads W1/W2/W9/W10/W11/W12 as the minimum validation set.

### IZ11 — Reuse the library's existing HTTP/metrics server - Severity: Major (carried M7)
* **Reviewer Lens:** `egm-zoom-out`
* **Affected Scope:** §4.1 (line ~98); §6.3 (line ~263); §10 `internal/health` (lines ~467-468); §11.5 (lines ~582-586)
* **Simplicity Rationale:** §4.1 states Normal mode sets up an HTTP/metrics server, yet §10 proposes a separate `internal/health` package and §11.5 lists endpoints as if a new server is needed.
* **Rationale & Recommendation:** Register `/health` and `/ready` on the library's existing mux/server instead of adding a new package/server.

### IZ12 — Project alignment unverifiable (no root documentation) - Severity: Major (carried M8)
* **Reviewer Lens:** `egm-zoom-out`
* **Affected Scope:** repository root (no `README.md`/`context.md`; only `go.mod` and `cdc-plan.md`)
* **Simplicity Rationale:** The zoom-out standard requires design alignment with high-level goals/philosophy in root documentation. The repository has none, so alignment cannot be verified from the plan alone.
* **Rationale & Recommendation:** Add a minimal `README.md` (or `context.md`) capturing project goals, non-goals, and architectural philosophy; reference it from the plan.

### IZ13 — Prior simplification recommendations remain unaddressed - Severity: Major
* **Reviewer Lens:** `egm-zoom-out`
* **Affected Scope:** whole document vs. `zoom_out_report.md`
* **Simplicity Rationale:** This intermediate review found no evidence that M2–M8 were acted on; instead schema-emission scope was added. The high-level architecture therefore did not improve and regressed modestly.
* **Rationale & Recommendation:** Before further feature work, apply the simplification cuts from the initial zoom-out (M2–M8) and re-review; treat schema emission as a separate, optional phase.

### Nits

#### IZ-N1 — Heartbeat delivery ambiguity - Severity: Nit (carried N1)
* **Affected Scope:** §9 (line ~437)
* **Simplicity Rationale:** §9 contains "Let me recheck" about whether heartbeat events reach the handler, leaving a correctness ambiguity in a finalized blueprint.
* **Rationale & Recommendation:** Resolve from library source before implementation; document the definitive behavior in one sentence.

#### IZ-N2 — Duplicate large-transaction handling entries - Severity: Nit (carried N2)
* **Affected Scope:** §8 items 3 and 14 (lines ~402, ~424)
* **Simplicity Rationale:** Two §8 items address the same large-tx memory risk.
* **Rationale & Recommendation:** Merge into one item; keep the mitigation (monitor tx size; reduce tx sizes at source).

#### IZ-N3 — Speculative `envelope.go` scaffolding - Severity: Nit (carried N3)
* **Affected Scope:** §10 `internal/handler/envelope.go` (line ~462); §15 open question 1 (line ~697)
* **Simplicity Rationale:** An optional Debezium-compatible envelope file is planned while the compatibility decision (§15 Q1) is still open.
* **Rationale & Recommendation:** Do not create the file until the open question is resolved; decide in Phase 2.

#### IZ-N4 — Speculative `custom.go` and `version.go` - Severity: Nit (carried N4)
* **Affected Scope:** §10 `internal/metrics/custom.go`, `internal/build/version.go` (lines ~470-472)
* **Simplicity Rationale:** Optional app-level metrics and a build-version package are scaffolded without concrete need.
* **Rationale & Recommendation:** Defer; use ldflags for version and library metrics only until a concrete metric is required.

#### IZ-N5 — Go version alignment - Severity: Nit (carried N5)
* **Affected Scope:** `go.mod` (line 3); §10 (line ~450); §15 (line ~688); §21 (line ~747)
* **Simplicity Rationale:** `go.mod` declares Go 1.27 while libraries require 1.25; the plan already tracks aligning to 1.25.
* **Rationale & Recommendation:** Align `go.mod` to `go 1.25` in Phase 1 and verify 1.27 compatibility is not needed.

#### IZ-N6 — Redundant app-level metrics - Severity: Nit (carried N6)
* **Affected Scope:** §11.1 app-level list (line ~558); schema metrics (line ~555)
* **Simplicity Rationale:** `cdc_process_rss_bytes` and `cdc_process_goroutines` duplicate Prometheus process collector output; schema-emitter metrics add more series without a stated consumer.
* **Rationale & Recommendation:** Drop duplicates; keep only metrics not already provided by libraries/collectors, and justify each new metric.

#### IZ-N7 — Deferred item left in optimization list - Severity: Nit (carried N7)
* **Affected Scope:** §8 item 13 (line ~422)
* **Simplicity Rationale:** "Memory-aware backpressure" is explicitly deferred but still listed among active optimizations.
* **Rationale & Recommendation:** Move to a "Future enhancements" note or remove to avoid confusion.

#### IZ-N8 — `Emitter` interface exposes a pure function as a method - Severity: Nit
* **Affected Scope:** §10 `Emitter` interface (lines ~509-518)
* **Simplicity Rationale:** `TypeFor(pgOID uint32) string` is a stateless mapping; exposing it as an interface method implies a collaborator where a package-level function suffices.
* **Rationale & Recommendation:** Make `TypeFor` a function in `typemap.go` unless multiple implementations are planned.

#### IZ-N9 — Schema record version semantics unspecified - Severity: Nit
* **Affected Scope:** §10 JSON shape (lines ~520-536); §5.1 (line ~148)
* **Simplicity Rationale:** The example uses `"version": 1` but the spec does not define how/when version increments or who consumes it.
* **Rationale & Recommendation:** Define versioning semantics or omit the field from MVP.

#### IZ-N10 — "Low overhead" schema claims unmeasured - Severity: Nit
* **Affected Scope:** §2 (line ~42); §8 item 16 (line ~428); §15 (line ~690)
* **Simplicity Rationale:** Schema emission overhead is asserted as low and guarded by caching, but no benchmark validates it; risk row only.
* **Rationale & Recommendation:** Add a benchmark assertion (allocs/op and ms per distinct table) in §12 before claiming low overhead.

## Summary

- Blockers: 0
- Major: 13
- Nits: 10

Primary theme: no simplification progress since the initial zoom-out; instead, schema-emission (Debezium-format Connect schema records) was added as MVP scope, increasing component count, topic count, type-mapping maintenance, and acceptance burden while contradicting the deferred "full DDL/schema-change events" item. High-level architecture regressed modestly; core data flow remains sound. Recommend cutting schema emission from MVP (or gating as an optional phase), applying the prior M2–M8 simplification cuts, and re-reviewing before further feature work.

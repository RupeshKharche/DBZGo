# Consolidated Review Report — cdc-plan.md

**Target:** `C:\Users\rupes\.opencode\plan\cdc-plan.md` (767 lines)
**Mode:** Consolidated (uninterrupted full flow, Stages 5–9)
**Reports synthesized:**
- `zoom_out_report.md` (Stage 5)
- `comprehension_report.md` (Stage 6)
- `critic_report.md` (Stage 7)
- `intermediate_zoom_out_report.md` (Stage 8)
- `implementation_readiness_report.md` (Stage 9)

---

## 1. Executive summary

The blueprint is thorough and well-researched against the two mandatory libraries, with strong correctness analysis (LSN/Kafka coupling, crash scenarios, delivery semantics). The review surfaces **4 Blockers, ~40 unique Major findings (after deduplication), and ~25 Nits**. The dominant themes are: (a) scope creep relative to the stated "thin wrapper" goal (schema emitter, interface/package proliferation, premature optimization, heavy deployment/benchmark scope); (b) missing required spec sections (Problem Statement, Alternatives Considered) and structural gaps (no TOC, orphaned H3); (c) implementation-readiness gaps (unverified library type names, missing config schema, connector wiring, shutdown ordering); (d) a handful of factual ambiguities (Go version contradiction, handler type name, heartbeat delivery, timescaleDB claim). No finding challenges the core architecture (single process per DB, at-least-once, backpressure). The plan is implementable once the blockers and a subset of majors are resolved.

---

## 2. Consolidated Blockers (must fix before implementation)

| ID | Consolidated action | Source findings | Location |
|---|---|---|---|
| B1 | **Resolve Go toolchain version.** Mandate `go 1.25` in `go.mod`, remove the "verify 1.27 compat" alternative, add CI version assertion. | IR B1; ZO N5; Critic "Go version contradiction"; Comprehension #1 | `go.mod:3`; §4.1; §10; §15 |
| B2 | **Pin the handler signature with full import paths.** Use one canonical type (the kafka library's `Message`) and `[]kafka.Message` for the wire messages; remove `*cdc.Message`/`*kafkacdc.Message` ambiguity. Add a Phase-3 compile check. | IR B2; Comprehension #8; Critic "Inconsistent type naming"; IR M13 | §6.9; §10 `Shaper` |
| B3 | **Verify whether relation messages reach the handler.** If not, redesign the schema-emitter trigger (first data event per table + relation hook) and document it before Phase 4. | IR B3 | §5.1; §9; §10 `Emitter` |
| B4 | **Add an "Alternatives Considered" section** comparing Debezium, multi-DB process, librdkafka, Avro/Registry, Kafka transactions, forking libs, with documented rejection reasons. | Critic "Missing Alternatives Considered" (Blocker) | new § (after §6 or §16) |

---

## 3. Consolidated Major findings (grouped by theme)

### 3.1 Scope creep vs. "thin wrapper"
- **M1 Schema emission subsystem (Major across ZO M1, Critic "Schema emission type mapping", IR M7/M8/M12, Comprehension #16).** Decide in Phase 2 whether schema emission ships in MVP. If yes: define version-bump detection (column signature diff), complete PG→Connect type map with fallback contract + metric, and schema topic config key. If no: remove `internal/schema`, its metrics, and the §17 acceptance criterion; keep library relation cache only. **Recommendation:** keep as an optional Phase-4+ feature, not MVP, per YAGNI.
- **M2 Interface/abstraction proliferation (ZO M2, IR N1).** Delete `Shaper`/`Runner`/`App` interfaces; keep concrete structs and the library's `Handler` func. Retain `Emitter` only if M1 survives.
- **M3 Over-fragmented package layout (ZO M3, IR M15).** Consolidate to `internal/{config,app,handler,health}` for MVP; defer `schema`, `metrics/custom.go`, `build/version.go`. Annotate every path in §10 with Create/Modify/Delete.
- **M4 Premature optimization catalog (ZO M5).** Defer `sync.Pool`, GC tuning, memory-aware backpressure, zero-copy pursuit until §12 data exists. Keep only existing library mechanisms in MVP.
- **M5 Heavy deployment/observability/benchmark scope (ZO M6).** MVP = Docker image + basic Prometheus + smoke load test. Defer K8s manifests, 6 dashboards, alert sets, full 12-workload matrix, Debezium comparison to post-MVP. Keep W1/W2/W9/W10/W11/W12 as minimum validation.

### 3.2 Architecture altitude & clarity
- **M6 Altitude drop into implementation weeds (ZO M4).** Keep §6.2 diagram, §6.3 component table, §6.9 interfaces at architecture level; move concurrency/buffering/optimization detail to an appendix or code. Retain the unbounded `streamTxBuffer` risk callout.
- **M7 Redundant summary sections (Critic "Redundant summary sections", IR M21).** Consolidate §18/§19/§21 into cross-references or trim to deltas.
- **M8 Overlapping §15/§16 (Critic "Overlapping sections", IR M22).** Merge into one numbered decision register with owner + due phase.
- **M9 Missing "Problem Statement" section (Critic, structural).** Add or retitle §1.
- **M10 No TOC for 760-line doc (Critic, structural).** Add TOC after title.
- **M11 Orphaned H3 "Source citations" (Critic, structural).** Promote to `## 22.` or nest under existing section.

### 3.3 Implementation-readiness gaps
- **M12 Connector construction/init/shutdown unspecified (IR M1, M4, M5, M6).** Document exact sequence (build CDC config → build kafka connector with handler → Start → WaitUntilReady → serve HTTP → block on signal → Close producer then connector), graceful shutdown ordering, exit codes, supervisor policy, Kafka reachability probe.
- **M13 Config schema missing (IR M2, M3, M12).** Provide complete example YAML and validation rules; define `TableTopicMapping` + partition-parent algorithm; add `SchemaTopic` config key with default.
- **M14 Library API type names unverified (IR M13, M14, M25).** Verify every cited type against library source before coding; record verified import paths; mark internal-symbol references as illustrative; verify or remove timescaleDB claim.
- **M15 Dedup header format unspecified (IR M9).** Specify header names/encodings; add contract tests.
- **M16 Domain adapter unspecified (IR M10).** Either consume library type directly or specify the struct.
- **M17 Observability wiring unspecified (IR M11).** Specify registration approach and metric names/labels.
- **M18 Library reuse of HTTP server (ZO M7, IR M4).** Register `/health` and `/ready` on the library's existing server rather than a new package.

### 3.4 Correctness & reliability
- **M19 Unbounded `streamTxBuffer` has no code guard (Critic "Unbounded streamTxBuffer", IR M? ).** Specify configurable max transaction size with hard failure/spill + test with 1M-row tx + RSS assertion. Treat as library gap.
- **M20 Panic-based recovery / poison-message loop (Critic, IR M6).** Define restart backoff, max restart rate, poison-skip decision and supervisor contract before Phase 5.
- **M21 Snapshot→stream consistency overstates consumer capability (Critic).** Reword to state duplicates possible at boundary; link to §7.4.
- **M22 Security gaps: PG TLS, DB privileges, secrets (Critic).** Add security subsection (PG TLS mode, GRANTs, slot/publication ownership, secret injection, non-root container).
- **M23 No HA/failover story (Critic).** Document RTO/RPO and failover procedure or state single-instance availability as a limit.
- **M24 No capacity model for WAL retention (Critic).** Tie max outage duration to disk; justify alert thresholds.
- **M25 Kafka producer `BatchBytes = MaxInt` reliance (Critic).** Add config validation rejecting non-positive batch byte limits + default + test.
- **M26 DLQ/poison handling (Critic).** Decide in Phase 2; document runbook + skip-count metric if deferred.
- **M27 Fixed `messageCH` size 1000 (Critic).** Benchmark channel-size impact in Phase 10; prefer upstream contribution over forking.
- **M28 Failover slots (PG17) status "Check" (Critic).** Scope out or assign validation phase.
- **M29 Benchmark measures library not wrapper (Critic).** Benchmark full wrapper with handler + schema emitter; report wrapper-vs-library overhead separately.
- **M30 Performance targets presented as objectives without baseline (Critic, IR M20/M24).** Relabel as hypotheses with validation gates and hardware assumptions; assign owner/date to TBD throughput target.

### 3.5 Factual ambiguities
- **M31 Heartbeat delivery ambiguity (ZO N1, Comprehension #7, Critic "Self-contradictory heartbeat", IR M17).** Replace "Let me recheck" with a definitive statement verified against library source (file/function reference).
- **M32 TimescaleDB claim unverified (Comprehension #2, IR M25).** Verify or remove.
- **M33 Go version contradiction (multiple).** Covered by B1.
- **M34 Subjective quality judgments (Critic, IR M18).** Neutralize to factual capability statements.
- **M35 Unverifiable performance hypothesis phrasing (Critic, IR M19).** Label as hypothesis.
- **M36 Subjective "Weaknesses/Strengths" headings (IR N12).** Rename to "Limitations"/"Capabilities".

### 3.6 Terminology & style
- **M37 Acronym expansion (Comprehension #11, #12, #16).** Expand SMTs, EOS, RF, KRaft on first use.
- **M38 Internal helper names undefined (Comprehension #13).** Define or avoid referencing.
- **M39 Vague "idempotent-ish" (Comprehension #14).** Clarify retry/partial-failure behavior.
- **M40 Ambiguous metric name `go_pq_cdc_cdc_latency_current(_milliseconds)` (Comprehension #18).** State actual metric name(s).
- **M41 Inconsistent units MiB/MB/KiB (Critic).** Standardize.
- **M42 Inconsistent terminology PostgreSQL/Postgres/PG (IR M23).** Standardize.
- **M43 Vague quantifiers "~high throughput" (IR M20).** Replace with number or "not published; measure in Phase 10".
- **M44 Event ordering across tables/partitions not addressed (Critic).** State per-partition-only guarantee.
- **M45 Buzzwords in title/scope (Critic, IR M19).** Soften or quantify.

---

## 4. Consolidated Nits (grouped)

- **N1** Duplicate large-tx handling entries in §8 (ZO N2).
- **N2** Speculative `envelope.go` scaffolding (ZO N3).
- **N3** Speculative `custom.go` and `version.go` (ZO N4).
- **N4** Redundant app-level metrics duplicating process collector (ZO N6).
- **N5** Deferred item left in optimization list (ZO N7).
- **N6** Heartbeat table config unspecified (IR N6).
- **N7** Snapshot worker count config unspecified (IR N5).
- **N8** Environment/secrets handling unspecified (IR N4).
- **N9** Phase tasks lack concrete commands (IR N3).
- **N10** Open questions/decisions not gated before Phase 4 (IR N7).
- **N11** Reuse of library integration-test helpers unspecified (IR N8).
- **N12** Reuse of benchmark harness unspecified (IR N9).
- **N13** Source citation file paths unverified (IR N10).
- **N14** Module path capitalization (IR N2).
- **N15** Duplicate lifecycle abstractions (IR N1).
- **N16** "Slot cleanup: manual / resnapshot cleanup" ambiguity (Comprehension #15).
- **N17** "activity checker" undefined (Comprehension #6).
- **N18** "readyCh" undefined (Comprehension #5).
- **N19** "lastAckCtx" undefined (Comprehension #4).
- **N20** "TableTopicMapping" / partition parent resolution undefined (Comprehension #3).
- **N21** Filler phrase "Let me recheck" (Critic, IR N11).
- **N22** At-most-once misuse guard absent (Critic).
- **N23** Open questions/decisions unassigned (Critic).
- **N24** Metrics high-cardinality residual risk (Critic).
- **N25** Redundant synonyms (IR N13).

---

## 5. Traceability matrix (raw finding → consolidated ID)

| Source report | Raw finding | Consolidated ID |
|---|---|---|
| zoom_out | M1 schema emission scope creep | M1 |
| zoom_out | M2 interface proliferation | M2 |
| zoom_out | M3 over-fragmented layout | M3 |
| zoom_out | M4 altitude drop | M6 |
| zoom_out | M5 premature optimization | M4 |
| zoom_out | M6 heavy deployment/obs/bench scope | M5 |
| zoom_out | M7 reuse library HTTP server | M18 |
| zoom_out | M8 project alignment unverifiable | (new README task) |
| comprehension | #1 Go version inconsistency | B1 |
| comprehension | #2 timescaleDB unexplained | M32 |
| comprehension | #3 TableTopicMapping undefined | M20 (M13) |
| comprehension | #4 lastAckCtx undefined | M19 |
| comprehension | #5 readyCh undefined | M19 |
| comprehension | #6 activity checker undefined | N17 |
| comprehension | #7 heartbeat ambiguity | M31 |
| comprehension | #8 handler type name inconsistent | B2 |
| comprehension | #9 snapshot worker model ambiguous | M? (fold into M12) |
| comprehension | #10 filtered-out-events paragraph | M21 |
| critic | Blocker: missing Alternatives Considered | B4 |
| critic | Major: missing Problem Statement | M9 |
| critic | Major: performance targets without baseline | M30 |
| critic | Major: unbounded streamTxBuffer no guard | M19 |
| critic | Major: panic-based recovery / poison loop | M20 |
| critic | Major: security gaps | M22 |
| critic | Major: Go version contradiction | B1 |
| critic | Major: benchmark measures library not wrapper | M29 |
| critic | Major: snapshot→stream consistency overstates | M21 |
| critic | Major: failover slots PG17 "Check" | M28 |
| critic | Major: no capacity planning WAL retention | M24 |
| critic | Major: no HA/failover story | M23 |
| critic | Major: Kafka BatchBytes = MaxInt reliance | M25 |
| critic | Major: DLQ/poison handling | M26 |
| critic | Major: fixed messageCH size 1000 | M27 |
| critic | Major: schema emission type mapping/version risk | M1 |
| critic | Major: self-contradictory heartbeat note | M31 |
| critic | Major: missing required standard headers | M9, M10, M11 |
| critic | Major: no TOC | M10 |
| critic | Major: orphaned H3 | M11 |
| critic | Major: subjective quality judgments | M34 |
| critic | Major: unverifiable performance hypothesis | M35 |
| critic | Major: redundant summary sections | M7 |
| intermediate zoom-out | 0 B / 13 M / 10 N (themes overlap with zoom-out M1–M8) | M1, M2, M3, M4, M5, M6, M7 |
| readiness | B1 Go toolchain | B1 |
| readiness | B2 handler signature | B2 |
| readiness | B3 schema emitter trigger | B3 |
| readiness | M1 connector construction/init/shutdown | M12 |
| readiness | M2 config schema missing | M13 |
| readiness | M3 topic routing config undefined | M13 |
| readiness | M4 health/metrics port conflict + Kafka probe | M18, M12 |
| readiness | M5 graceful shutdown ordering | M12 |
| readiness | M6 error handling/panic/supervisor | M20 |
| readiness | M7 Debezium Connect type mapping incomplete | M1 |
| readiness | M8 schema version bump detection undefined | M1 |
| readiness | M9 dedup header format unspecified | M15 |
| readiness | M10 domain adapter undefined | (drop adapter per §6.9) |
| readiness | M11 observability wiring unspecified | M17 |
| readiness | M12 schema topic name config field missing | M13 |
| readiness | M13 library API type names unverified | M14 |
| readiness | M14 internal symbol references as facts | M14 |
| readiness | M15 file list lacks Create/Modify/Delete markers | M3 |
| readiness | M17 heartbeat uncertain prose | M31 |
| readiness | M18 subjective judgments | M34 |
| readiness | M19 marketing/hyperbole | M45 |
| readiness | M20 vague quantifiers | M43 |
| readiness | M21 redundant summaries | M7 |
| readiness | M22 overlapping §15/§16 | M8 |
| readiness | M23 inconsistent terminology | M42 |
| readiness | M24 TBD throughput target | M30 |
| readiness | M25 unverified timescaleDB claim | M32 |

---

## 6. Recommended next steps

1. **Resolve the 4 blockers first** (B1–B4), especially B1 (Go version) and B3 (schema trigger), since they gate compilation and the schema feature.
2. **Make the scope decision on schema emission (M1)** in Phase 2 before any code is written; this single decision removes or retains ~6 majors and an entire package.
3. **Cut MVP scope per M3/M4/M5** (interface/package proliferation, premature optimization, heavy deployment/benchmark scope) to keep the wrapper thin and shippable.
4. **Add missing spec sections** (Problem Statement, Alternatives Considered, TOC, security subsection, capacity model) — low effort, high review value.
5. **Resolve factual ambiguities** (heartbeat delivery, timescaleDB claim, Go version) by verifying against library source in Phase 1 and documenting definitively.
6. **Assign owners and phases** to every item in §15/§16 (merged register) before Phase 4, per IR N7.
7. **Re-run the affected review stages** (at most one re-audit per stage) after edits to confirm convergence.

---

## 7. Counts

| Stage | Blocker | Major | Nit |
|---|---|---|---|
| Zoom-out (5) | 0 | 8 | 7 |
| Comprehension (6) | 0 | 10 | 8 |
| Critic (7) | 1 | 22 | 9 |
| Intermediate zoom-out (8) | 0 | 13 | 10 |
| Implementation readiness (9) | 3 | 24 | 13 |
| **Consolidated (dedup)** | **4** | **~40** | **~25** |

---

*Generated by the consolidated (uninterrupted) review flow. Individual stage reports are preserved in the plan directory.*

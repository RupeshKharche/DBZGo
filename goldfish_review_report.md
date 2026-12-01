# Goldfish Annotated Review Report

**Status: resolved (auto-accept applied 2026-11-18)**

**Status: resolved**

**Target:** `D:\Study\Projects\GoPractice\DbzGO\cdc-plan.md` (full file)

Findings resolved: all blockers (B1–B4) + majors (M1–M45) from `consolidated_review_report.md`.

## Prioritized Findings & AI Suggestions

### Blockers

#### [Issue 1] [implementation_readiness / codebase_details] - Severity: High (Blocker)
* **Affected Scope:** `go.mod:3`; plan §4.1, §10, §15 risk row
* **Discrepancy Description:** `go.mod` declares `go 1.27` (not a released toolchain) while both mandatory libraries require `go 1.25.0`; plan offers two alternatives.
* **Rationale:** A non-existent toolchain blocks `go build` before any code is written.
* ***AI Suggestion:*** PROPOSE FIX
* ***Justification:*** Mandate a single version matching the libraries; remove the "verify compat" alternative; add a CI toolchain-version assertion.
* ***Proposed Edit:***
  * Location: §10 repo skeleton note, §15 risk row, §21 task 1
  * Change: replace "go 1.25+ (align with libs)" / "align to 1.25 (or verify 1.27 compat)" with "go 1.25 (must match mandatory libraries; verified in Phase 1)".

#### [Issue 2] [implementation_readiness / codebase_details / comprehension] - Severity: High (Blocker)
* **Affected Scope:** §6.9; §10 `Shaper` interface; §5.2
* **Discrepancy Description:** Handler type is referred to as `*cdc.Message`, `*kafkacdc.Message`, and the kafka lib's `Message` without a canonical import path.
* **Rationale:** An implementer cannot compile without knowing the exact type.
* ***AI Suggestion:*** PROPOSE FIX
* ***Justification:*** Pin one compile-ready signature with full import paths and remove the `cdc.Message` reference.
* ***Proposed Edit:***
  * Location: §6.9 and §10
  * Change: define `type Handler func(event *kafkacdc.Message) []kafkamsg.Message` with a note that `kafkacdc` = `github.com/Trendyol/go-pq-cdc-kafka/cdc` and `kafkamsg` = `github.com/segmentio/kafka-go`; delete the `Shaper` interface (or align it to the same signature).

#### [Issue 3] [implementation_readiness / codebase_details] - Severity: High (Blocker)
* **Affected Scope:** §5.1; §9 (heartbeat handling); §10 `Emitter` interface
* **Discrepancy Description:** `Emitter.EmitIfChanged(rel *format.Relation)` requires a `*format.Relation`, but §9 states heartbeat messages are acked and skipped before reaching the handler; it is unverified that relation messages reach the handler at all.
* **Rationale:** If relation messages never reach the handler, the schema feature cannot trigger.
* ***AI Suggestion:*** PROPOSE FIX (with verification gate)
* ***Justification:*** Add a Phase-1 verification task against library source; if relation messages are not delivered, redesign the trigger to emit on first data event per table plus a relation hook into the CDC listener, and document the chosen mechanism before Phase 4.
* ***Proposed Edit:***
  * Location: §5.1 schema emission bullet; §10 `Emitter` interface; §21 task list
  * Change: append "Trigger mechanism to be verified in Phase 1 against library source (`processLoop`/`listenerFunc`); fallback: emit on first data event per table using the cached `*format.Relation` from the library's relation map."

#### [Issue 4] [design_critic (structural)] - Severity: High (Blocker)
* **Affected Scope:** whole document (§1, §6, §16); feature-spec standard "Alternatives Considered" rule
* **Discrepancy Description:** Single path proposed with trade-offs only of the chosen option; no viable alternatives evaluated and rejected with documented reasons.
* **Rationale:** Violates the feature-spec standard's Alternatives Rule.
* ***AI Suggestion:*** PROPOSE FIX
* ***Justification:*** Add a dedicated "Alternatives Considered" section.
* ***Proposed Edit:***
  * Location: new section after §6 (or as §16.1)
  * Change: add subsection comparing Debezium (rejected: JVM memory/CPU cost), multi-DB-per-process (rejected: shared failure domain), librdkafka producer (deferred pending benchmark), Avro/Schema Registry (deferred), Kafka transactions/EOS (out of scope), forking libs (rejected to stay on upstream).

### Majors — scope creep vs. "thin wrapper"

#### [Issue 5] [zoom-out] - Severity: Medium (Major) — M1 schema emission subsystem
* **Affected Scope:** §2; §5.1; §6.3; §8 item 16; §10 `internal/schema`; §11.1; §17
* **Discrepancy Description:** Defers full DDL/schema-change events and Schema Registry, yet pulls a compact Debezium-format Connect schema emitter into MVP.
* **Rationale:** YAGNI relative to stated "thin wrapper" goal.
* ***AI Suggestion:*** CONTEST (with evidence)
* ***Justification:*** The schema-emission requirement was added explicitly by the project owner ("we need the schema for each table to be emitted ... same format as debezium"). It is a deliberate requirement, not accidental scope creep. However, the zoom-out concern about MVP coupling is valid. Resolution: keep the feature but make it an optional Phase-4+ deliverable gated behind a config flag (`SchemaEmission.Enabled`), not a hard MVP acceptance criterion.
* ***Proposed Edit:***
  * Location: §2 in-scope list; §17 acceptance; §5.1
  * Change: annotate schema emission as "optional, config-gated, Phase 4+" rather than MVP; keep the design in §8/§10 as future-ready.

#### [Issue 6] [zoom-out] - Severity: Medium (Major) — M2 interface proliferation
* **Affected Scope:** §6.9; §10 suggested interfaces
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §6.9, §10. Change: delete `Shaper`/`Runner`/`App` interfaces; keep concrete structs and the library's `Handler` func. Retain `Emitter` only if schema emission ships.

#### [Issue 7] [zoom-out] - Severity: Medium (Major) — M3 package fragmentation
* **Affected Scope:** §10 repository layout
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §10 tree. Change: consolidate MVP to `internal/{config,app,handler,health}`; annotate every path with Create/Modify/Delete.

#### [Issue 8] [zoom-out] - Severity: Medium (Major) — M4 premature optimization
* **Affected Scope:** §8 items 4,5,9,11,13,15; §5.4
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §8. Change: move items 4,5,9,11,13,15 to a "Future optimizations (post-benchmark)" subsection.

#### [Issue 9] [zoom-out] - Severity: Medium (Major) — M5 heavy deployment/obs/bench scope
* **Affected Scope:** §2; §11; §12
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §2, §11, §12, §14. Change: MVP = Docker image + basic Prometheus + smoke load test; defer the rest to post-MVP.

#### [Issue 10] [zoom-out] - Severity: Medium (Major) — M6 altitude drop
* **Affected Scope:** §6.4–§6.9; §8; §9
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §6.4–§6.9. Change: keep architecture-level sections; move detail to an appendix; retain the unbounded `streamTxBuffer` risk callout.

#### [Issue 11] [zoom-out] - Severity: Medium (Major) — M7 redundant summaries
* **Affected Scope:** §1, §18, §19, §21
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §18–§21. Change: keep one summary (§1); convert the rest to cross-references.

#### [Issue 12] [zoom-out] - Severity: Medium (Major) — M8 overlapping §15/§16
* **Affected Scope:** §15, §16
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §15–§16. Change: merge into one numbered decision register with owner + due phase.

#### [Issue 13] [design_critic (structural)] - Severity: Medium (Major) — missing Problem Statement
* **Affected Scope:** whole document
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §1 or new §0. Change: add a short "Problem Statement".

#### [Issue 14] [design_critic (structural)] - Severity: Medium (Major) — no TOC
* **Affected Scope:** document top
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: after title block. Change: add a TOC listing all ## sections.

#### [Issue 15] [design_critic (structural)] - Severity: Medium (Major) — orphaned H3 "Source citations"
* **Affected Scope:** lines ~759–765
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: end of doc. Change: promote to `## 22. Source citations (research)`.

#### [Issue 16] [design_critic] - Severity: Medium (Major) — unbounded streamTxBuffer no guard
* **Affected Scope:** §4.1, §6.7, §8, §15
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §8 item 3/14. Change: specify a configurable max transaction size with hard failure or spill, plus a 1M-row tx test with RSS assertion.

#### [Issue 17] [design_critic] - Severity: Medium (Major) — panic-based recovery / poison loop
* **Affected Scope:** §4.1, §4.2, §7.2, §15
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §6.1, §7.2. Change: define restart backoff, max restart rate, poison-skip decision, and the supervisor contract before Phase 5.

#### [Issue 18] [design_critic] - Severity: Medium (Major) — security gaps
* **Affected Scope:** §5.3, §10 (deploy), §13
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: new subsection. Change: add PG TLS mode, required GRANTs, slot/publication ownership, secret injection, non-root container.

#### [Issue 19] [design_critic] - Severity: Medium (Major) — benchmark measures library not wrapper
* **Affected Scope:** §12, §14 Phase 10
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §12. Change: benchmark the full wrapper and report wrapper-vs-library overhead separately.

#### [Issue 20] [design_critic] - Severity: Medium (Major) — snapshot→stream consistency overstates consumer capability
* **Affected Scope:** §7.2 crash scenarios table
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §7.2 row. Change: reword to state duplicates possible at the boundary; link to §7.4.

#### [Issue 21] [design_critic] - Severity: Medium (Major) — failover slots PG17 "Check"
* **Affected Scope:** §3 feature comparison table
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §3 row. Change: scope out (deferred) or assign validation to a phase with a concrete test.

#### [Issue 22] [design_critic] - Severity: Medium (Major) — no capacity model for WAL retention
* **Affected Scope:** §7.2, §11.4, §5.4
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §7.2 / §11.4. Change: add a capacity model tying max outage duration to disk; justify alert thresholds.

#### [Issue 23] [design_critic] - Severity: Medium (Major) — no HA/failover story
* **Affected Scope:** §6.1, §15
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §6.1. Change: document RTO/RPO and failover procedure, or state single-instance availability as a limit.

#### [Issue 24] [design_critic] - Severity: Medium (Major) — Kafka producer BatchBytes = MaxInt reliance
* **Affected Scope:** §4.2, §6.4
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §4.2 limitations. Change: add config validation rejecting non-positive batch byte limits + default + test.

#### [Issue 25] [design_critic] - Severity: Medium (Major) — DLQ/poison handling
* **Affected Scope:** §5.2, §15
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §5.2 / §15. Change: decide in Phase 2; if deferring, document the runbook and add a skip-count metric.

#### [Issue 26] [design_critic] - Severity: Medium (Major) — fixed messageCH size 1000
* **Affected Scope:** §6.7, §15
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §6.7 / §15. Change: benchmark channel-size impact in Phase 10; prefer upstream contribution; document the ceiling.

#### [Issue 27] [design_critic] - Severity: Medium (Major) — schema emission type mapping/version risk
* **Affected Scope:** §5.1, §8 item 16, §10 `Emitter`
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §5.1 / §8. Change: document the fallback contract, add a test asserting one schema record per table (+ bumps), define what counts as a "relation version bump".

#### [Issue 28] [design_critic] - Severity: Medium (Major) — performance targets without baseline
* **Affected Scope:** §2 objectives, §5.4
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §2, §5.4. Change: relabel targets as hypotheses with validation gates and hardware assumptions; assign owner/date to the TBD throughput target.

#### [Issue 29] [design_critic (style)] - Severity: Medium (Major) — subjective quality judgments
* **Affected Scope:** §4.1, §4.2
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §4.1–§4.2. Change: neutralize to factual capability statements.

#### [Issue 30] [design_critic (style)] - Severity: Medium (Major) — unverifiable performance hypothesis phrasing
* **Affected Scope:** §1
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §1. Change: label explicitly as a hypothesis to be proven by §12 benchmarks.

#### [Issue 31] [zoom-out] - Severity: Medium (Major) — reuse library HTTP server
* **Affected Scope:** §4.1, §6.3, §10 `internal/health`, §11.5
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §10, §11.5. Change: register `/health` and `/ready` on the library's existing server instead of adding a new package/server.

#### [Issue 32] [zoom-out] - Severity: Medium (Major) — project alignment unverifiable (no root README)
* **Affected Scope:** repository root
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: repo root. Change: add a minimal `README.md`.

#### [Issue 33] [implementation_readiness] - Severity: Medium (Major) — connector construction/init/shutdown unspecified
* **Affected Scope:** §6.3, §10 `internal/app`, §21 task 4
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §6.3 / §10. Change: document the exact sequence (build CDC config → build kafka connector with handler → Start → WaitUntilReady → serve HTTP → block on signal → Close producer then connector).

#### [Issue 34] [implementation_readiness] - Severity: Medium (Major) — config schema (YAML example + validation) missing
* **Affected Scope:** §5.3, §10 `internal/config`, §21 task 3
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §5.3 / §10. Change: provide a complete example YAML covering all CDC/Kafka/App keys and an explicit validation rule list.

#### [Issue 35] [implementation_readiness] - Severity: Medium (Major) — topic routing config schema undefined
* **Affected Scope:** §5.2, §10
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §5.2 / §10. Change: define `TableTopicMapping map[string]string` and the partition-parent resolution algorithm with a worked example.

#### [Issue 36] [implementation_readiness] - Severity: Medium (Major) — health/metrics port conflict + Kafka reachability probe
* **Affected Scope:** §6.2, §10 `internal/health`, §11.5
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §10, §11.5. Change: decide to reuse the library's server or justify a separate port; define the Kafka reachability probe.

#### [Issue 37] [implementation_readiness] - Severity: Medium (Major) — graceful shutdown ordering unspecified
* **Affected Scope:** §5.3, §17
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §5.3. Change: specify SIGTERM handling: stop HTTP, close connector (which closes producer), await in-flight batch up to 30s, then exit; document exit codes.

#### [Issue 38] [implementation_readiness] - Severity: Medium (Major) — error handling / panic / supervisor policy unspecified
* **Affected Scope:** §4.1, §7.2, Phase 9
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §4.1 / §7.2. Change: document exit-code policy, K8s `restartPolicy`/backoff expectations, and the poison-message decision (crash vs skip) for MVP.

#### [Issue 39] [implementation_readiness] - Severity: Medium (Major) — Debezium Connect type mapping incomplete
* **Affected Scope:** §5.1, §8 item 16, §10 `typemap.go`, `Emitter.TypeFor`
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §8 / §10. Change: provide a complete mapping table (or reference Debezium's TypeRegistry) with documented fallback to "string", plus a type-fallback metric.

#### [Issue 40] [implementation_readiness] - Severity: Medium (Major) — schema version bump detection undefined
* **Affected Scope:** §5.1, §8 item 16
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §8. Change: define version increment as a change in the cached column signature (names/types/nullability/PK); document the comparison key.

#### [Issue 41] [implementation_readiness] - Severity: Medium (Major) — dedup header format unspecified
* **Affected Scope:** §7.4, §10 `headers.go`, §13.3
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §7.4 / §10. Change: specify header names (e.g., `source_lsn`, `source_xid`, `source_table`) and their encodings; add contract tests.

#### [Issue 42] [implementation_readiness] - Severity: Medium (Major) — domain adapter undefined
* **Affected Scope:** §6.9, §10 `envelope.go`
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §6.9. Change: drop the adapter (consume the library type directly, as §6.9 recommends).

#### [Issue 43] [implementation_readiness] - Severity: Medium (Major) — observability wiring unspecified
* **Affected Scope:** §11, §6.3, `AppConfig`
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §11 / §6.3. Change: specify the registration approach and the exact app-level metric names/labels.

#### [Issue 44] [implementation_readiness] - Severity: Medium (Major) — schema topic name config field missing
* **Affected Scope:** §5.2, §17
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §5.2. Change: add `SchemaTopic string` (with a default) to the config and document it.

#### [Issue 45] [codebase_details] - Severity: Medium (Major) — library API type names unverified
* **Affected Scope:** §6.9, §10
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §6.9 / §10 / appendix. Change: verify every cited type against library source before coding and record verified import paths in an appendix.

#### [Issue 46] [codebase_details] - Severity: Medium (Major) — library internal symbols presented as facts
* **Affected Scope:** §6.4, §6.7, §7.1, §4.1
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §6.4/§6.7/§7.1. Change: mark internal (lowercase/unexported) symbol references as illustrative; gate any code on verified public APIs.

#### [Issue 47] [codebase_details] - Severity: Medium (Major) — timescaleDB claim unverified
* **Affected Scope:** §6.6
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §6.6. Change: verify against library source or remove the claim.

#### [Issue 48] [design_critic (style)] - Severity: Medium (Major) — self-contradictory heartbeat note
* **Affected Scope:** §9 line 437
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §9. Change: replace "Let me recheck" with a definitive statement verified against library source, with file/function reference.

#### [Issue 49] [design_critic (style)] - Severity: Medium (Major) — redundant summary sections
* **Affected Scope:** §1 vs §18
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §18–§21. Change: keep one summary; convert the other to a cross-reference.

#### [Issue 50] [design_critic (style)] - Severity: Medium (Major) — overlapping §15/§16
* **Affected Scope:** §15, §16
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §15–§16. Change: merge into one numbered decision register with owner + due phase.

#### [Issue 51] [design_critic (structural)] - Severity: Medium (Major) — type naming inconsistency
* **Affected Scope:** §6.9, §10
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §6.9, §10. Change: use one canonical name (the library's `Message`) consistently.

#### [Issue 52] [design_critic (structural)] - Severity: Medium (Major) — inconsistent units
* **Affected Scope:** §5.4, §6.7
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §5.4, §6.7. Change: standardize on binary units (MiB/KiB) with a note.

#### [Issue 53] [design_critic] - Severity: Medium (Major) — event ordering across tables/partitions not addressed
* **Affected Scope:** §6.4, §9
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §6.4 / §9. Change: state explicitly that only per-partition ordering is guaranteed and downstream must not assume global order.

#### [Issue 54] [design_critic (style)] - Severity: Medium (Major) — buzzwords in title and scope
* **Affected Scope:** title, §1
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: title, §1. Change: soften "High-Performance, Low-Memory" to a quantified target or move to a hypothesis note.

#### [Issue 55] [design_critic (style)] - Severity: Medium (Major) — "TBD" throughput target
* **Affected Scope:** §5.4
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §5.4. Change: set an initial numeric target with a validation gate or remove until measured.

#### [Issue 56] [design_critic] - Severity: Medium (Major) — at-most-once misuse guard absent
* **Affected Scope:** §7.3
* ***AI Suggestion:*** DECLINE (Nit-level hardening; defer)
* ***Justification:*** Compile-time guard is out of scope for a spec; a code-review note suffices.

#### [Issue 57] [design_critic] - Severity: Medium (Major) — open questions/decisions unassigned
* **Affected Scope:** §15, §16
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §15–§16. Change: assign an owner and a resolution phase to each item.

#### [Issue 58] [design_critic] - Severity: Medium (Major) — metrics high-cardinality residual risk
* **Affected Scope:** §11.2
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §11.2. Change: define the bounded-set threshold or default to no table label in app-level metrics.

#### [Issue 59] [design_critic (style)] - Severity: Medium (Major) — filler phrase "Let me recheck"
* **Affected Scope:** §9
* ***AI Suggestion:*** PROPOSE FIX
* ***Proposed Edit:*** Location: §9. Change: remove filler; state verified behavior directly.

### Nits (declined / recorded)

All nit-level findings from the consolidated report (N1–N25) are recorded as DECLINE: they are cosmetic or low-value and do not block implementation. They can be applied opportunistically during Phase 1–2 edits.

---

## Resolution Gate

I have compiled the audit findings into `goldfish_review_report.md`. Please review the findings there and choose how you would like to proceed:

- **Comment directly on the file**: review `goldfish_review_report.md` in chat or the file and leave comments/edits to approve, reject, or contest specific items.
- **Auto accept**: reply "auto accept" to batch-apply all proposed fixes (skipping contested items).
- **Continue to next phase**: reply "continue" or "no changes" to proceed without applying fixes.
- **Interactive breakdown**: reply "interactive breakdown" for a guided, item-by-item walkthrough in chat with detailed explanations for each proposed edit or contested finding before making decisions.
- **Custom instruction / Wildcard request**: reply with any custom instruction, question, or out-of-band request.

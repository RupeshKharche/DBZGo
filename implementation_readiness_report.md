# Goldfish Review Report

**Target:** `cdc-plan.md` (full file, lines 1–766)

## Reviewer Status

| Reviewer | Status |
| --- | --- |
| `implementation_readiness` | completed |
| `codebase_details` | completed |
| `style` | completed |

## Prioritized Findings (Blockers -> Major -> Nits)

### B1. Go toolchain version mismatch (go.mod declares 1.27, libraries require 1.25) - Severity: Blocker
* **Reviewer Lens:** `implementation_readiness`, `codebase_details`
* **Affected Scope:** `go.mod:3`; plan §4.1, §10 (repo skeleton), §15 risk row
* **Discrepancy Description**: `go.mod` declares `go 1.27`, which is not a released Go toolchain, while both mandatory libraries require `go 1.25.0`. The plan offers two alternatives ("align to 1.25 (or verify 1.27 compat)"), leaving the decision to the implementer.
* **Rationale & Recommendation**: A non-existent toolchain blocks `go build` before any code is written. Mandate `go 1.25` in `go.mod`, remove the "verify compat" alternative, and add a CI step asserting the toolchain version.

### B2. Handler signature type is ambiguous (cdc.Message vs kafkacdc.Message vs kafka lib Message) - Severity: Blocker
* **Reviewer Lens:** `implementation_readiness`, `codebase_details`
* **Affected Scope:** §6.9 (lines 313–343); §10 `Shaper` interface (line 504); §5.2
* **Discrepancy Description**: The plan defines `Handler func(event *cdc.Message)` and a `Message` struct attributed to "the kafka lib", then defines `Shaper.Shape(m *kafkacdc.Message)`. It never states which concrete type the implementer's handler receives, and `kafka.Message` is used to mean both the connector's message and a Kafka wire message.
* **Rationale & Recommendation**: Pin one compile-ready signature with full import paths (e.g. `func(event *kafkacdc.Message) []kafka.Message` where `kafka` is the connector's message package, not segmentio), and remove the `cdc.Message` reference. Add a compile check in Phase 3.

### B3. Schema emitter trigger depends on relation messages that may never reach the handler - Severity: Blocker
* **Reviewer Lens:** `implementation_readiness`, `codebase_details`
* **Affected Scope:** §5.1 (DDL/schema emission); §9 (heartbeat handling, line 437); §10 `Emitter` interface (lines 509–517)
* **Discrepancy Description**: `Emitter.EmitIfChanged(rel *format.Relation)` requires a `*format.Relation`, but §9 explicitly states heartbeat messages are acked and skipped before reaching the handler. The plan never establishes that relation messages are delivered to the handler at all; if they are not, the schema feature cannot trigger.
* **Rationale & Recommendation**: Verify against library source whether relation messages reach the handler. If not, redesign the trigger (e.g. emit on first data event per table plus on a relation-message hook into the CDC listener) and document the chosen mechanism before Phase 4.

### M1. Connector construction, init order, and shutdown sequence unspecified - Severity: Major
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §6.3 component table; §10 `internal/app/app.go`; §21 task 4
* **Discrepancy Description**: No constructor signature, initialization order, or close ordering is given; the implementer must read library source to wire `Start`/`WaitUntilReady`/`Close`/`SetMetricCollectors`.
* **Rationale & Recommendation**: Document the exact sequence (build CDC config → build kafka connector with handler → Start → WaitUntilReady → serve HTTP → block on signal → Close producer then connector) with verified function names.

### M2. Config schema (YAML example + validation rules) missing - Severity: Major
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §5.3; §10 `internal/config`; §21 task 3
* **Discrepancy Description**: Only `AppConfig` fields are shown; no full example config and no validation rules despite "Config validation: yes".
* **Rationale & Recommendation**: Provide a complete example YAML covering all CDC/Kafka/App keys and an explicit validation rule list (required fields, ranges, cross-field constraints).

### M3. Topic routing configuration schema undefined - Severity: Major
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §5.2 ("TableTopicMapping + partition table parent resolution"); §10
* **Discrepancy Description**: No data structure or algorithm is given for mapping tables to topics or resolving partition parents.
* **Rationale & Recommendation**: Define `TableTopicMapping map[string]string` (or equivalent) and the parent-resolution algorithm, with a worked example.

### M4. Health/metrics port conflict and Kafka reachability probe unspecified - Severity: Major
* **Reviewer Lens:** `implementation_readiness`, `codebase_details`
* **Affected Scope:** §6.2 (HTTP server); §10 `internal/health`; §11.5
* **Discrepancy Description**: The library already runs an HTTP/metrics server, yet the plan adds a separate health server with `AppConfig.HealthPort`; it is unclear whether to reuse or duplicate, and how `/ready` checks Kafka reachability is undefined.
* **Rationale & Recommendation**: Decide to reuse the library's server (register `/health`, `/ready`) or justify a separate port; define the Kafka reachability probe (e.g. producer metadata call with timeout).

### M5. Graceful shutdown ordering unspecified - Severity: Major
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §5.3 (30s timeout); §17 acceptance (drain within 30s)
* **Discrepancy Description**: Signal handling, drain sequence, and per-component timeouts are not detailed.
* **Rationale & Recommendation**: Specify SIGTERM handling: stop HTTP, close connector (which closes producer), await in-flight batch up to 30s, then exit; document exit codes.

### M6. Error handling, panic, and supervisor policy unspecified - Severity: Major
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §4.1 (panic-based recovery); §7.2; §9 Phase 9
* **Discrepancy Description**: The plan assumes a supervisor restarts on panic but never specifies exit codes, restart policy, or poison-message handling, leaving crash-loop risk unaddressed.
* **Rationale & Recommendation**: Document exit-code policy, Kubernetes `restartPolicy`/backoff expectations, and the poison-message decision (crash vs skip) for MVP.

### M7. Debezium Connect type mapping incomplete - Severity: Major
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §5.1; §8 item 16; §10 `typemap.go`; `Emitter.TypeFor`
* **Discrepancy Description**: Only example mappings (int2/int4/int8, numeric, timestamp, json/jsonb, bytea, bool) are given; arrays, enums, ranges, inet, uuid, money, etc. are left to the implementer.
* **Rationale & Recommendation**: Provide a complete mapping table (or reference Debezium's TypeRegistry) with a documented fallback to "string", plus a type-fallback metric.

### M8. Schema version bump detection undefined - Severity: Major
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §5.1 ("on relation version bump"); §8 item 16
* **Discrepancy Description**: pgoutput relation messages carry no version field, so "relation version bump" is undefined.
* **Rationale & Recommendation**: Define version increment as a change in the cached column signature (names/types/nullability/PK); document the comparison key.

### M9. Dedup header format unspecified - Severity: Major
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §7.4; §10 `headers.go`; §13.3 contract tests
* **Discrepancy Description**: Header key names and value encodings (string vs bytes, LSN format) are not defined, so the downstream dedup contract is untestable.
* **Rationale & Recommendation**: Specify header names (e.g. `source_lsn`, `source_xid`, `source_table`) and their encodings, and add contract tests asserting them.

### M10. Domain adapter struct undefined - Severity: Major
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §6.9 ("define an adapter in internal/handler"); §10 `envelope.go`
* **Discrepancy Description**: The plan recommends an adapter but gives no struct definition or mapping, leaving a design choice to the implementer.
* **Rationale & Recommendation**: Either drop the adapter (consume the library type directly, as §6.9 recommends) or specify the struct and its mapping fields.

### M11. Observability wiring unspecified - Severity: Major
* **Reviewer Lens:** `implementation_readiness`, `codebase_details`
* **Affected Scope:** §11; §6.3 (Metrics collector); `AppConfig`
* **Discrepancy Description**: It is unclear how app-level metrics register with the library's Prometheus registry and how `SetMetricCollectors` is used.
* **Rationale & Recommendation**: Specify the registration approach (shared registry vs separate) and the exact app-level metric names/labels.

### M12. Schema topic name config field missing - Severity: Major
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §5.2 ("configurable name"); §17 acceptance
* **Discrepancy Description**: The schema topic name is called configurable but no config key is defined.
* **Rationale & Recommendation**: Add `SchemaTopic string` (with a default) to the config and document it.

### M13. Library API type names unverified - Severity: Major
* **Reviewer Lens:** `codebase_details`
* **Affected Scope:** §6.9 (`cdcconfig.Config`, `kafkacfg.Connector`, `format.Relation`, `format.Snapshot`, `kafkacdc.Message`, `pq.LSN`)
* **Discrepancy Description**: The plan uses unverified aliases/type names for the libraries' public APIs; if any is wrong, the wrapper will not compile.
* **Rationale & Recommendation**: Verify every cited type against library source before coding and record the verified import paths in an appendix.

### M14. Library internal symbol references presented as facts - Severity: Major
* **Reviewer Lens:** `codebase_details`
* **Affected Scope:** §6.4; §6.7; §7.1; §4.1 (messageCH, messageBuffer, streamTxBuffer, connMu, mu, flushLock, UpdateConfirmedXLogPos, sendRunStandbyStatusUpdate, isHeartbeatMessage, NewSnapshotMessage, lastAckCtx)
* **Discrepancy Description**: Internal (lowercase/unexported) symbols are cited as exact names without source verification; the implementer may attempt to reference them.
* **Rationale & Recommendation**: Mark these as illustrative in the plan and gate any code on verified public APIs; do not reference unexported symbols.

### M15. Proposed file list lacks Create/Modify/Delete markers - Severity: Major
* **Reviewer Lens:** `codebase_details`
* **Affected Scope:** §10 repository tree (lines 446–486)
* **Discrepancy Description**: The file list does not mark each path as Create/Modify/Delete, so reviewers cannot tell what is new vs changed.
* **Rationale & Recommendation**: Annotate every path in §10 with `Create`/`Modify`/`Delete`.

### M17. Heartbeat paragraph written as uncertain first-person prose - Severity: Major
* **Reviewer Lens:** `style`
* **Affected Scope:** §9, line 437
* **Discrepancy Description**: "auto-acked, not delivered to handler? Actually delivered but detected as heartbeat → ack + skip listener? Let me recheck: ... Yes, heartbeat events are not delivered to handler." is conversational and uncertain, unsuitable for an engineering spec.
* **Rationale & Recommendation**: Rewrite as a definitive statement, or mark the claim as unverified pending source check.

### M18. Subjective quality judgments of the libraries - Severity: Major
* **Reviewer Lens:** `style`
* **Affected Scope:** §4.1 line 116 ("Mature for single-DB CDC. Strong correctness features... Suitable as foundation."); §4.2 line 133 ("Good for at-least-once Kafka publishing with strong ordering within a batch.")
* **Discrepancy Description**: Evaluative language ("Mature", "Strong", "Good", "Suitable") is presented as fact without measurable criteria.
* **Rationale & Recommendation**: Replace with factual capability statements (e.g. "provides visibility guard, streaming-tx handling, TOAST handling") and move opinion to a clearly labeled assessment section.

### M19. Marketing/hyperbole in title and summary - Severity: Major
* **Reviewer Lens:** `style`
* **Affected Scope:** Title; §1 line 12 ("thin, production-grade wrapper")
* **Discrepancy Description**: "High-Performance, Low-Memory" and "production-grade" are unproven marketing claims; §1 itself frames performance as a hypothesis.
* **Rationale & Recommendation**: Remove or quantify (e.g. "targets ≤256 MiB RSS at 10k eps") and align with the hypothesis framing in §1.

### M20. Vague quantifiers - Severity: Major
* **Reviewer Lens:** `style`
* **Affected Scope:** §4.1 ("claims ~high throughput"); §12.1
* **Discrepancy Description**: "~high throughput" is not a number and cannot be validated.
* **Rationale & Recommendation**: Replace with the library's published number or "not published; measure in Phase 10".

### M21. Redundant duplicate summaries (§1 vs §18) - Severity: Major
* **Reviewer Lens:** `style`
* **Affected Scope:** lines 10–25 and 733–735
* **Discrepancy Description**: §18 "Final: recommended architecture" largely repeats §1's executive summary.
* **Rationale & Recommendation**: Keep one summary; convert the other to a cross-reference.

### M22. Overlapping sections §15 and §16 - Severity: Major
* **Reviewer Lens:** `style`
* **Affected Scope:** lines 696–714
* **Discrepancy Description**: "Open questions" (§15) and "Open technical decisions" (§16) overlap and split related decisions across two lists.
* **Rationale & Recommendation**: Merge into one numbered decision register with owner and due phase.

### M23. Inconsistent terminology (PostgreSQL/Postgres/PG) - Severity: Major
* **Reviewer Lens:** `style`
* **Affected Scope:** throughout
* **Discrepancy Description**: Three variants are used interchangeably.
* **Rationale & Recommendation**: Standardize on "PostgreSQL" in prose and "PG" only in identifiers/metrics.

### M24. TBD throughput target without owner or date - Severity: Major
* **Reviewer Lens:** `style`
* **Affected Scope:** §5.4 table ("Throughput single instance ≥ 50k eps (TBD)")
* **Discrepancy Description**: A target is marked TBD with no owner or resolution phase.
* **Rationale & Recommendation**: Assign to Phase 10 benchmark and add a decision date.

### M25. Unverified library feature claim (timescaleDB support) - Severity: Major
* **Reviewer Lens:** `codebase_details`
* **Affected Scope:** §6.6 (goroutine model)
* **Discrepancy Description**: The plan lists a "timescale sync goroutine (if enabled)" as part of the library's model; this cannot be verified from the workspace and is not mentioned elsewhere.
* **Rationale & Recommendation**: Verify against library source or remove the claim.

### N1. Duplicate lifecycle abstractions (App vs Runner vs Shaper) - Severity: Nit
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §6.9 (lines 315–318); §10 (lines 499–506)
* **Discrepancy Description**: `App`, `Runner`, and `Shaper` overlap; the plan also says "one Handler func is enough".
* **Rationale & Recommendation**: Collapse to a single lifecycle interface and one handler function.

### N2. Module path capitalization - Severity: Nit
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** `go.mod:1` (`module DbzGO`); §10
* **Discrepancy Description**: Capitalized module paths are case-sensitive and can cause tooling friction.
* **Rationale & Recommendation**: Consider a lowercase module path before first release.

### N3. Phase tasks lack concrete commands - Severity: Nit
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §14 Phase 1–3
* **Discrepancy Description**: Tasks like "Clone, build examples, run unit tests" have no commands.
* **Rationale & Recommendation**: Add the exact `go`/`docker` commands per phase.

### N4. Environment/secrets handling unspecified - Severity: Nit
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §5.3 ("env/secret mount (app responsibility)")
* **Discrepancy Description**: No minimal spec for env vars vs mounted files.
* **Rationale & Recommendation**: Document the supported secret sources and precedence.

### N5. Snapshot worker count configuration unspecified - Severity: Nit
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §6.6
* **Discrepancy Description**: "configurable workers via instance count" is not tied to a config key.
* **Rationale & Recommendation**: Name the config field and its default.

### N6. Heartbeat table configuration unspecified - Severity: Nit
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §5.1
* **Discrepancy Description**: Heartbeat table setup (name, schema, enable/disable) is not specified.
* **Rationale & Recommendation**: Document the heartbeat table config and library defaults.

### N7. Open questions/decisions not gated before Phase 4 - Severity: Nit
* **Reviewer Lens:** `implementation_readiness`
* **Affected Scope:** §15–§16
* **Discrepancy Description**: Open decisions are listed but not gated as exit criteria for MVP.
* **Rationale & Recommendation**: Add a decision gate (all §15/§16 items resolved) before Phase 4.

### N8. Reuse of library integration-test helpers unspecified - Severity: Nit
* **Reviewer Lens:** `codebase_details`
* **Affected Scope:** §13.2
* **Discrepancy Description**: "Reuse library integration patterns" is vague about which helpers/containers.
* **Rationale & Recommendation**: Name the specific testcontainers patterns and helpers to reuse.

### N9. Reuse of benchmark harness unspecified - Severity: Nit
* **Reviewer Lens:** `codebase_details`
* **Affected Scope:** §12; §10 `benchmark/`
* **Discrepancy Description**: "Reuse/extend library harness" does not state which files or entry points.
* **Rationale & Recommendation**: List the library benchmark files to copy and the extension points.

### N10. Source citation file paths unverified - Severity: Nit
* **Reviewer Lens:** `codebase_details`
* **Affected Scope:** lines 761–765
* **Discrepancy Description**: Cited library file paths (connector.go, stream.go, etc.) are presented as verified but cannot be checked from the workspace.
* **Rationale & Recommendation**: Mark citations as "as of v1.13.16" and re-verify during Phase 1.

### N11. Filler and wordiness - Severity: Nit
* **Reviewer Lens:** `style`
* **Affected Scope:** various (e.g. §9 line 437)
* **Discrepancy Description**: Phrases such as "Let me recheck" add noise without signal.
* **Rationale & Recommendation**: Remove filler; keep declarative statements.

### N12. Subjective "Weaknesses/Strengths" headings - Severity: Nit
* **Reviewer Lens:** `style`
* **Affected Scope:** §4.1–§4.2
* **Discrepancy Description**: Headings frame objective observations as opinion.
* **Rationale & Recommendation**: Rename to "Limitations" and "Capabilities".

### N13. Redundant adjacent synonyms - Severity: Nit
* **Reviewer Lens:** `style`
* **Affected Scope:** various
* **Discrepancy Description**: Phrases repeat the same concept (e.g. "crash/recovery").
* **Rationale & Recommendation**: Collapse to a single term.

---

**Counts by severity per reviewer:**

- `implementation_readiness`: 3 Blocker, 12 Major, 7 Nit (22 total)
- `codebase_details`: 3 Blocker, 7 Major, 3 Nit (13 total)
- `style`: 0 Blocker, 8 Major, 3 Nit (11 total)

**Consolidated totals (deduplicated):** 3 Blocker, 24 Major, 13 Nit (40 total).

Artifact written to: `D:\Study\Projects\GoPractice\DbzGO\implementation_readiness_report.md`

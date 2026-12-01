# Goldfish Review Report

**Target:** `D:\Study\Projects\GoPractice\DbzGO\cdc-plan.md` (full file, FeatureRange = entire document)

## Reviewer Status

| Reviewer | Status |
| --- | --- |
| design_critic (egm-design) | completed |
| structural (egm-structural) | completed |
| style (egm-style) | completed |

*Note: Nested subagent spawning was unavailable (depth limit); this report was compiled by the synthesizer applying each reviewer lens directly, per the persona definitions and the feature-spec standard.*

## Prioritized Findings (Blockers -> Major -> Nits)

### Missing "Alternatives Considered" section - Severity: Blocker
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** Whole document (§1, §6, §16); standard requires "Alternatives Considered"
* **Discrepancy Description**: The blueprint proposes a single path (one Go process per DB, segmentio/kafka-go producer, JSON values, compact schema emission) and discusses trade-offs only of the chosen option (§6.1). No viable alternatives are evaluated and rejected with documented reasons (e.g., Debezium itself, multi-DB-per-process, librdkafka producer, Avro/Schema Registry, Kafka transactions, forking the libraries).
* **Rationale & Recommendation**: Violates the feature-spec standard's Alternatives Rule, which states the spec fails without this. Add a dedicated "Alternatives Considered" section comparing at least: Debezium (rejected for memory/JVM cost), multi-DB process (rejected for shared failure domain), librdkafka (deferred pending benchmark), Avro/Registry (deferred), Kafka transactions/EOS (out of scope), and forking libs (rejected to stay on upstream).

### Missing explicit Problem Statement section - Severity: Major
* **Reviewer Lens:** `structural`
* **Affected Scope:** Whole document; standard lists "Problem Statement" as required (§2.1 of standard)
* **Discrepancy Description**: The document opens with an executive summary describing what will be built, but never states the business/user problem (why a PostgreSQL CDC platform is needed, what gap existing tooling leaves).
* **Rationale & Recommendation**: Add a short "Problem Statement" section (or retitle §1) describing the motivation and the gap Debezium/other tools leave for this use case. Required by the feature-spec standard.

### Performance targets presented as objectives without baseline - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §2 (Objectives), §5.4 (Non-functional targets table)
* **Discrepancy Description**: Targets such as ≥50k eps, 100k eps RSS ≤512 MiB, p99 ≤500 ms, and ≥50k eps single instance are stated as objectives with "TBD" validation, with no baseline measurement, hardware justification, or achievability analysis. Some are framed as if settled.
* **Rationale & Recommendation**: Relabel as hypotheses, attach validation gates (Phase 7/10), and record the hardware assumptions behind each number. Avoid committing SLAs before benchmarking.

### Unbounded `streamTxBuffer` has no code-level guard - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §4.1, §6.7, §8 (items 3, 14), §15 (risk table)
* **Discrepancy Description**: The buffer holds all messages of a streaming transaction until commit and is acknowledged as unbounded/OOM-prone. Mitigation is purely operational ("app-level tx sizing"); no in-code max-transaction-size guard, spill-to-disk, or fail-loud behavior is specified.
* **Rationale & Recommendation**: Specify a configurable max transaction size with a hard failure (or spill) before Phase 7, plus a test with a 1M-row transaction and an RSS assertion. Treat library gap explicitly.

### Panic-based recovery and poison-message restart loop - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §4.1, §4.2, §7.2, §15
* **Discrepancy Description**: Corrupted connections and visibility-guard failures panic and rely on an external supervisor; poison messages cause a crash loop with no skip/DLQ path. Supervisor/backoff strategy is deferred to Phase 9.
* **Rationale & Recommendation**: Define restart backoff, max restart rate, and a poison-skip decision (even if "no DLQ in MVP") before Phase 5, and document the supervisor contract (systemd/K8s restart policy) in §6.1.

### Security gaps: PG TLS, DB privileges, secrets unspecified - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §5.3 (Operational), §10 (deploy), §13
* **Discrepancy Description**: Kafka SASL/TLS is specified, but PostgreSQL TLS, least-privilege DB roles (replication/slot/publication/heartbeat table), and secret handling are unspecified ("app responsibility"). No security section exists.
* **Rationale & Recommendation**: Add a security subsection: PG TLS mode, required GRANTs, slot/publication ownership, secret injection, and container non-root user. Required before production deployment.

### Go version contradiction - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §10 (`go 1.25+`), §15 (risk: "go.mod 1.27 vs libs 1.25")
* **Discrepancy Description**: §10 says align to Go 1.25, while §15's risk table states the project go.mod is 1.27. Contradictory; could block the build.
* **Rationale & Recommendation**: Resolve to a single Go version (1.25 to match libraries) and update both locations plus the repo skeleton task.

### Benchmark measures the library, not our wrapper - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §12 (Benchmarking methodology), §14 (Phase 10)
* **Discrepancy Description**: The benchmark plan compares Debezium vs go-pq-cdc, but our connector adds handler shaping, topic routing, and schema emission overhead that are not measured. Results would not validate our own NFRs.
* **Rationale & Recommendation**: Benchmark the full wrapper (with handler + schema emitter enabled) under the §12 workloads, and report wrapper-vs-library overhead separately.

### Snapshot→stream consistency claim overstates consumer capability - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §7.2 (crash scenarios table)
* **Discrepancy Description**: The row claims "no gap/dup via LSN dedup in consumer", but consumer-side LSN dedup is not part of this system (out of scope). At-least-once means duplicates at the snapshot boundary are expected.
* **Rationale & Recommendation**: Reword to state duplicates possible at the boundary and that downstream dedup (using LSN/XID headers) is required; link to §7.4.

### Failover slots (PG17) status left as "Check" - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §3 (feature comparison table, row "Failover slots (PG17)")
* **Discrepancy Description**: Status is "Check" with no resolution, owner, or phase assignment, leaving an unresolved compatibility question for a production feature.
* **Rationale & Recommendation**: Either scope it out explicitly (deferred) or assign validation to a phase with a concrete test; update the table.

### No capacity planning for WAL retention under backpressure - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §7.2, §11.4 (alerts), §5.4
* **Discrepancy Description**: Backpressure correctly stalls CDC and retains WAL, but no disk-capacity model, max retained WAL, or sizing guidance is given; alert thresholds (10/50 GB) are arbitrary.
* **Rationale & Recommendation**: Add a capacity model tying max outage duration to disk, and justify alert thresholds against it.

### No high-availability / failover story for a DB's connector - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §6.1, §15
* **Discrepancy Description**: One process per DB is a single point of failure for that database's CDC; RTO/RPO and failover (slot takeover on another host) are not addressed. Distributed snapshot coordination exists but streaming failover does not.
* **Rationale & Recommendation**: Document RTO/RPO and a failover procedure (slot on standby, process restart on new node) or explicitly state single-instance availability as a limit.

### Kafka producer `BatchBytes = MaxInt` reliance - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §4.2 (limitations), §6.4
* **Discrepancy Description**: The producer relies on a custom batch byte limit while the underlying Writer's BatchBytes is MaxInt; a misconfigured or zero custom limit could produce unbounded batches.
* **Rationale & Recommendation**: Add config validation rejecting non-positive batch byte limits and a default, with a test.

### DLQ / poison handling beyond oversized messages - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §5.2, §15 (risk table)
* **Discrepancy Description**: DLQ is "skipOversized only"; poison messages crash-loop. The gap is acknowledged but no decision or interim mitigation is specified.
* **Rationale & Recommendation**: Decide in Phase 2 whether consumers handle poison; if deferring, document the operational runbook (restart with skip flag) and add a metric for skip count.

### Schema emission type mapping and version tracking risk - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §5.1, §8 (item 16), §10 (Emitter interface)
* **Discrepancy Description**: Exotic PG types fall back to "string" with unspecified downstream impact; relation-version tracking could miss a re-emit if version is not bumped on all DDL. No test for schema message count == distinct tables.
* **Rationale & Recommendation**: Document the fallback contract, add a test asserting one schema record per table (plus bumps), and define what counts as a "relation version bump".

### Fixed `messageCH` size of 1000 as throughput ceiling - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §6.7 (buffering table), §15
* **Discrepancy Description**: The channel size is hardcoded in the library; the plan treats forking to tune it as a risk but proposes no benchmark of channel size vs throughput or upstream contribution.
* **Rationale & Recommendation**: Benchmark channel size impact in Phase 10 and prefer upstream contribution over forking; document the ceiling.

### Self-contradictory heartbeat delivery note - Severity: Major
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §9 (Event flow and transaction processing)
* **Discrepancy Description**: The heartbeat bullet says "auto-acked, not delivered to handler? Actually delivered but detected as heartbeat → ack + skip listener? Let me recheck", leaving the actual behavior unresolved in the spec.
* **Rationale & Recommendation**: Replace with a definitive statement verified against library source, with the file/function reference.

### Missing required standard headers ("Problem Statement", "Alternatives Considered") - Severity: Major
* **Reviewer Lens:** `structural`
* **Affected Scope:** Whole document (heading hierarchy)
* **Discrepancy Description**: Against the feature-spec standard's required areas, the document has no "Problem Statement" or "Alternatives Considered" headers (it has "Executive summary", "Project scope and objectives", "Architecture design", "Risks...").
* **Rationale & Recommendation**: Add both headers (or map existing sections explicitly) so a fresh reader can locate each required area.

### No table of contents for a 760-line document - Severity: Major
* **Reviewer Lens:** `structural`
* **Affected Scope:** Document top (after title)
* **Discrepancy Description**: A 760-line blueprint has no TOC, making navigation and review of cross-references (e.g., "see §5.1, §6.3") difficult.
* **Rationale & Recommendation**: Add a TOC after the title block listing all ## sections.

### "Source citations" orphaned as H3 after final separator - Severity: Major
* **Reviewer Lens:** `structural`
* **Affected Scope:** Lines 759-765 (after §21)
* **Discrepancy Description**: "### Source citations (research)" appears as an H3 following the final `---` separator with no parent H2, breaking heading hierarchy.
* **Rationale & Recommendation**: Promote to `## 22. Source citations (research)` or move under an existing section.

### Subjective quality judgments in library assessment - Severity: Major
* **Reviewer Lens:** `style`
* **Affected Scope:** §4.1, §4.2 ("Production readiness assessment")
* **Discrepancy Description**: Phrases like "Mature for single-DB CDC", "Strong correctness features", "Good for at-least-once Kafka publishing", "Suitable as foundation" are subjective evaluations without cited evidence or criteria.
* **Rationale & Recommendation**: Neutralize to factual statements (e.g., "supports X feature set; lacks Y") or cite the evidence (version, tests) behind each judgment.

### Unverifiable performance hypothesis phrased as expectation - Severity: Major
* **Reviewer Lens:** `style`
* **Affected Scope:** §1 (Executive summary, performance hypothesis)
* **Discrepancy Description**: "Go's lower per-event allocation footprint and in-process (no JVM) memory model should reduce RSS and GC pauses versus Debezium" is an unproven expectation presented as rationale for the whole project.
* **Rationale & Recommendation**: Label explicitly as a hypothesis to be proven by §12 benchmarks; avoid implying a result.

### Redundant summary sections - Severity: Major
* **Reviewer Lens:** `style`
* **Affected Scope:** §18 (Final summary), §19 (critical decisions), §21 (next tasks); overlap with §1, §14
* **Discrepancy Description**: §18, §19 and §21 largely repeat §1, §14 and §15 content, increasing maintenance burden and risk of drift.
* **Rationale & Recommendation**: Consolidate into cross-references or trim to deltas only.

### Inconsistent type naming (`cdc.Message` vs kafka lib `Message`) - Severity: Nit
* **Reviewer Lens:** `structural`
* **Affected Scope:** §6.9 (line ~321), §10 (line ~505)
* **Discrepancy Description**: §6.9's handler contract uses `*cdc.Message` while §10's Shaper interface uses `*kafkacdc.Message`; the kafka library's type is `Message`. Naming inconsistency.
* **Rationale & Recommendation**: Use one canonical name (the library's `Message`) consistently, or document the adapter naming.

### Inconsistent units (MiB vs MB, KiB) - Severity: Nit
* **Reviewer Lens:** `structural`
* **Affected Scope:** §5.4, §6.7
* **Discrepancy Description**: Targets mix binary (MiB/KiB) and decimal (MB) units without clarification.
* **Rationale & Recommendation**: Standardize on binary units (MiB/KiB) with a note, or state both.

### Event ordering across tables/partitions not addressed - Severity: Nit
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §6.4, §9
* **Discrepancy Description**: Ordering guarantees are stated per-partition by key, but cross-table/cross-partition ordering (needed for transactional consistency downstream) is not discussed.
* **Rationale & Recommendation**: State explicitly that only per-partition ordering is guaranteed and downstream must not assume global order.

### Buzzwords in title and scope - Severity: Nit
* **Reviewer Lens:** `style`
* **Affected Scope:** Line 3 (title), §1
* **Discrepancy Description**: "High-Performance, Low-Memory" and "production-grade wrapper" are marketing-style claims not yet substantiated.
* **Rationale & Recommendation**: Soften to "PostgreSQL CDC Platform in Go — Technical Blueprint" and substantiate performance claims via benchmarks.

### "TBD" throughput target - Severity: Nit
* **Reviewer Lens:** `style`
* **Affected Scope:** §5.4 (throughput row)
* **Discrepancy Description**: Target cell reads "≥ 50k eps (TBD)", leaving the target undefined.
* **Rationale & Recommendation**: Either set an initial numeric target with a validation gate or remove from the table until measured.

### At-most-once misuse guard absent - Severity: Nit
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §7.3
* **Discrepancy Description**: The doc notes calling `ctx.Ack()` early breaks correctness but provides no compile-time or review guard against it.
* **Rationale & Recommendation**: Add a code-review/lint note or a wrapper that prevents direct Ack in handlers.

### Open questions and decisions left unresolved - Severity: Nit
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §15 (open questions), §16 (decisions)
* **Discrepancy Description**: Multiple decisions (Kafka client, serialization format, envelope compatibility, DLQ, multi-tenant) are listed but unassigned; risk of scope creep during implementation.
* **Rationale & Recommendation**: Assign an owner and a resolution phase to each item in §16.

### Metrics high-cardinality residual risk - Severity: Nit
* **Reviewer Lens:** `design_critic`
* **Affected Scope:** §11.2
* **Discrepancy Description**: Table-name labels are allowed "if bounded set"; with many tables this becomes high cardinality. Guidance is vague.
* **Rationale & Recommendation**: Define the bounded-set threshold or default to no table label in app-level metrics.

### Filler phrase "Let me recheck" - Severity: Nit
* **Reviewer Lens:** `style`
* **Affected Scope:** §9
* **Discrepancy Description**: The parenthetical "Let me recheck:" is conversational filler in an engineering spec.
* **Rationale & Recommendation**: Remove; state the verified behavior directly.
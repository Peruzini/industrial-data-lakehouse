# DATA-02P — Wave 01 parallel delivery

## Checkpoint
Technical baseline: b0f7db308b82c18f98244f321cdf7d827cc324f4; PR #1 draft; run 47538564829 (push), 4/4 jobs success on 2026-12-05. Main remains e6924a155b186dae9ba4ff28ae5b96aa2d080a18. Foundation gate passed within its stated scope: structural contracts, lint/compile, local Delta roundtrip/merge replay/time travel, Compose and PostgreSQL readiness/SQL. Docker Spark image build, transitive lock/security review, and row-level contracts are not certified.

Purpose: independent public Data Engineering portfolio, not another dashboard project. Build a reproducible vertical slice before expanding into full MVP. Zero new paid services; synthetic data only; no Worker, Desktop Commander, cloud provisioning or merge main. Keep one technical integration gate per wave. Development and validation remain distinct from publication.

## Wave 01 — Sources and Bronze foundation
All fronts start on the exact DATA-02P planning commit (same runtime as the technical baseline). D owns source completeness and typed source contracts; E owns Bronze generic ingest; O owns runtime and operations scaffolding; B owns business semantics. See CONTRACTS-v0.2.md and individual work packages. Existing seven source contract JSON files remain draft until D completes and Q reconciles them. No front may silently redefine shared interfaces.

| Front | Branch | Deliverable |
|---|---|---|
| D | feature/data-02b-d-sources | deterministic dev data, source contracts and adapters |
| E | feature/data-03-e-bronze | batch envelope, raw Delta persistence and replay |
| O | feature/data-02b-o-runtime | Docker image verification tooling, run manifest, diagnostics |
| B | feature/data-02b-b-business | grain, KPI and mart contracts, independent expected-results fixtures |
| Q | integration/data-wave-01 | reconcile all four PRs, integrated dev fixture, one gate |

Do not merge sibling branches into one another. Deliver each front in a draft PR against the common planning branch with exact SHA, changed paths, tests, limitations and handoff. Q reconciles a separate integration branch; no merge to main. If an interface needs changing, record a contract change request with affected consumers and obtain approval before implementation. Independent fixtures use shared contract v0.2; D source-specific draft details must not block E's generic envelope or B's independent arithmetic.

## CI and execution economy
Existing workflow triggers on feature/** and integration/** pushes; retain it until Q explicitly authorizes a change. Prefer a single complete candidate push per front; no routine workflow_dispatch or duplicate reruns. If the existing workflow does not exercise new front tests, record that limitation; O proposes the coverage change, Q installs it before the integrated gate. Planning branch operations/** is documentary and intentionally outside existing push filters. Do not mark an unexecuted test PASS. Do not repeat the foundation run only to certify documentation.

## Q01 acceptance
1. Complete and review all source contracts; dev profile generated twice with identical logical content; four source modes exercised with bounded fixtures.
2. Raw envelope and manifest validation, source reconciliation, durable Bronze Delta write/read, replay and conflicting identity handling; failed batches cannot become successful by advancing a watermark.
3. Runtime reproducibility: CI-hosted Docker Spark build/run with actual integration test, PostgreSQL fixture/query, controlled retries and failure evidence; no paid infra.
4. Independent B fixtures: correct grain, process/basis separation, revisions, overlapping intervals, zero denominators and signed costs. Gold calculation code is not a Wave 01 deliverable.
5. One integrated CI run on exact SHA covers unit/contract/integration/compose tests plus end-to-end dev slice, records generated counts, accepted/rejected/replayed counts, manifest hash and environment. Distinguish actual from expected.
6. Gate B only after all source requirements met. Gate C (full Silver/Gold) remains pending. No new major stage until Q reports actual evidence and user authorizes continuation.

## Out of scope
MVP 4.2M and stress 63M generation, full Silver/Gold, Airflow DAG implementation, Databricks/Fabric account activity, Power BI visual work and publishing. Future optimization/security hardening is explicit, not implied by this wave.

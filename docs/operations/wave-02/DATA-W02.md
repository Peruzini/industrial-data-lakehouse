# DATA-W02 — Silver parallel production

Baseline d1468ac32d9c70899880bfa6e7ea9c9173e731e6, Q01 run 47541414617: 46 passed, 14,674 persisted distinct Bronze events, replay 14,401 with zero inserts, failed conflict preserved cursor. Full source coverage partial. Keep main, Q01 branch and its evidence unchanged.

| Front | Branch | Ownership |
|---|---|---|
| D | feature/w02-d-coverage | ingestion/silver_inputs.py, simulation extensions, tests/w02_d, docs/sources/w02 |
| E | feature/w02-e-history | silver_history/**, tests/w02_e, docs/engineering/w02 |
| O | feature/w02-o-quarantine | silver_ops/**, tests/w02_o, docs/dataops/w02 |
| B | feature/w02-b-quality | silver_quality/**, tests/w02_b, docs/business/w02 |
| Q | integration/data-wave-02 | shared contracts, pipeline, real Spark/Delta integration, one gate |

All fronts use common SILVER-INTERFACE.md. First increments are bounded Python reference components, not deployed distributed transforms. D expands source coverage; real source-specific transport for every entity is a separate requirement, not satisfied by canonical fixtures alone. E implements chronological history and later distributed persistence, incremental checkpoints and actual merge. B validates schemas, reference relationships and domain rules; O owns durable quarantine and publication manifests. No unilateral shared registry edits. Q resolves policies and runs all suites on combined SHA. Branch-specific unit tests via one shared focused workflow; no repeated Q01 full workflow on W02 feature pushes. Draft PRs against operations/data-w02, no merge main. Integration branch retains full inherited CI and Q adds Silver end-to-end tests. No paid services, cloud, Worker or Desktop Commander.

Acceptance Q02: all 19 entity snapshots from declared source routes reconciled to Bronze; type/precision/nullability and business/FK checks, negative fixtures; deterministic CDC incl late events, same-time ordering, tombstones and conflict; nonoverlapping SCD2 with actual Delta persistence and replay; quarantine with provenance and reprocessing status; verified publication manifest/checkpoint (no multi-table atomicity claim); complete integrated CI with counts and measured evidence. Full domain coverage may remain partial if unresolved; no PASS claim beyond tested scope. Gold/BI, Airflow and managed platforms later.

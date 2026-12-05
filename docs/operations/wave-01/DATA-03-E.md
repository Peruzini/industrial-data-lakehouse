# Front E — Bronze engineering (DATA-03-E)

Branch: feature/data-03-e-bronze. Ownership: src/industrial_lakehouse/bronze/**, tests/bronze/**, docs/engineering/**. No edits to source-specific contracts, shared Spark helper or dependencies without Q proposal.

E1: define generic raw Delta schema and validate C2 manifest (relative safe paths, count, hashes, batch/source consistency, event identity). Work on independent small fixture, not D's unmerged code.
E2: implement append/merge strategy with stable event identity, same-content replay, conflicting payload rejection, retention of invalid payload text and provenance. Do not discard raw malformed content because a domain value fails.
E3: durable result C3, fail-closed batch conflict policy, repeat after partial failure and demonstrate Delta readback. State concurrency and atomicity limitations. No cursor ownership; O handles durable success policy.
E4: tests for real Delta insert/read/replay, multiple events per entity, conflict within and across batches, malformed manifest, failure recovery, input count reconciliation. Measure only actual tests. Handoff interface and evidence to Q. Silver/SCD2 and Gold production code are future waves.

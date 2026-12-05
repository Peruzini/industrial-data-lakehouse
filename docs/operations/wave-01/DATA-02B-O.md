# Front O — Runtime and DataOps foundation (DATA-02B-O)

Branch: feature/data-02b-o-runtime. Ownership: src/industrial_lakehouse/observability/**, src/industrial_lakehouse/operations/**, scripts/ops/**, tests/operations/**, docs/dataops/**, orchestration/README.md. Existing Dockerfile, compose.yaml, dependency files and CI workflow are shared/Q-owned.

O1: document local runtime prerequisites, actual Docker Spark image build/run procedure, PostgreSQL readiness/fixture connectivity, environment redaction and cleanup. Propose required CI changes with path scope and commands (no routine dispatch).
O2: implement C3 attempt/run manifest writer and local cursor state with atomic file replace, explicit committed-success gate and failure recovery; no cross-table or multi-process atomicity claim.
O3: pure diagnostics/retry policy, bounded attempts, structured logs and metrics (duration, counts, failure status). Test interruption, stale cursor, failed result and idempotent retry. No paid services.
O4: propose CI test discovery (new unit/contract/real integration suites), one Q gate, hosted Docker Spark validation, artifact summary excluding data/secrets. Airflow implementation and its separate pinned environment deferred to DATA-06; only map planned orchestration and dependencies. Handoff to Q.

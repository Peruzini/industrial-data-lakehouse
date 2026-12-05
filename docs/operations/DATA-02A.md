# DATA-02A — Foundation and next wave

Public portfolio; no credentials, employer data or paid services. Branch feature/data-02a-foundation, draft PR against main. One candidate gate. Do not merge or publish GitHub Pages without approval.

Gate A: structural contract tests, lint, Python compile, Compose configuration, PostgreSQL readiness and Spark/Delta write/read/MERGE replay + version read. Evidence must match candidate SHA. Docker Spark image build is a separate verification if not run by CI. No production infrastructure, Airflow DAG or source simulator in this gate.

## Ownership after foundation acceptance

Freeze an accepted baseline before opening four branches.
- D: contracts, src/simulation, src/ingestion source adapters, source fixture tests. Specify remaining source contracts before generators.
- E: src/bronze, src/silver, src/gold technical transforms, Spark/Delta tests. Use frozen source/Gold interfaces; no KPI changes.
- O: orchestration, runtime deployment profiles, observability, CI proposals. Airflow constraints isolated from Spark.
- B: business model, sql, Power BI design, metric specs and reconciliation fixtures. No direct changes to E implementation.
- Q: shared schemas/interfaces, cross-front conflicts and one integrated gate. Shared dependency/config changes require coordination.

Next DATA-02B/parallel wave plan: finalize remaining source and output contracts, deterministic seed profiles, failure scenario manifest, explicit source ordering and pagination, fixtures and ownership. Open only after Gate A and approval. No broad repeated CI or speculative infrastructure.

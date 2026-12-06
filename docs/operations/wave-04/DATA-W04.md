# DATA-W04 — Orchestration, governance, lineage, observability

Approved Q03 baseline c49cb76bc18b1927913cccf7c45b88a3e53023bb. Run 47659211154: 76/76, 33 isolated files, 3/3 jobs; 25 Gold tables, 6 marts, 925 mart rows, replay no-op. Evidence artifact 15992560553. Keep exact Q03 branch and main unchanged.

| Front | Branch | Ownership |
|---|---|---|
| D | feature/w04-d-orchestration | orchestration/**, dags/**, tests/w04_d: Airflow DAG and stage execution |
| E | feature/w04-e-lineage | lineage/**, tests/w04_e: version-level graph and export |
| B | feature/w04-b-governance | governance/**, tests/w04_b: dataset ownership, classification, quality policy and registry |
| O | feature/w04-o-observability | monitoring/**, tests/w04_o: structured events, run metrics, freshness and alert rules |
| Q | integration/data-wave-04 | actual Airflow run and failure/retry/replay evidence |

Initial increments are testable components, not live deployment. Airflow 3.4.0 / Python 3.11 candidate via official constraints, separate from Spark environment; official docs https://airflow.apache.org/docs/apache-airflow/stable/installation/installing-from-pypi.html. Local development only, no paid cloud. Manual schedule at opening; daily scheduling enabled only after explicit execution contract and complete test. Existing CI remains isolated per file for integration; focused workflow excludes full Q03 on branch pushes. Q04 will use a dedicated Airflow environment/job and retain all existing Spark tests without requiring Airflow in every test process; integrate test inventory explicitly, no silent skips.

Q04 acceptance: DAG import and actual local Airflow run of Sources/Bronze/Silver/Gold with real Delta publication, retry transient failure only, immutable per-run evidence, no advancement on failure, resume/replay, version-level lineage with complete registered edges and rejection lineage, ownership and policy gates, metrics and test alerts, no secrets in logs, failed scenario preserves prior publication. No claim of distributed scheduler, enforced enterprise IAM, column-level automatic lineage, live notification delivery, production SLA or real source CDC. W05 managed platforms only after Q04.

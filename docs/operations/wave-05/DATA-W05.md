# DATA-W05 — Managed Lakehouse portability

Q04 approved exact 43bb2e512436162a47a812082d827bd054e1dd14, CI 47679407972 (89 regression tests + 2 Airflow tests, 7 stages and 4 scenarios, 25 Gold tables, 66 governance entries, 96 lineage nodes/215 edges). Keep baseline and main unchanged.

Four workstreams: D Databricks Free Edition preflight and managed Delta notebook; E bounded portable pinned snapshot export/import and transformation compatibility; B Fabric OneLake schema mapping and conditional notebook validation; O managed platform evidence, quotas and cost guard. Branches feature/w05-d-databricks, feature/w05-e-portability, feature/w05-b-fabric, feature/w05-o-platform-controls. Initial focused CI verifies local behavior only. W05B binds full release export and native transformations; Q05 requires actual managed workspace evidence, or explicit BLOCKED if unavailable. No paid resources.

Databricks Free Edition is serverless-only, quota-limited, restricted outbound access and noncommercial. No classic clusters, Maven JVM setup or private networking; Spark Connect restricts RDD/JVM and certain configuration APIs. Managed Unity Catalog tables by name; volume for staged non-tabular files, not table locations. Use existing dedicated writable dev schema, no automatically provisioned workspace/catalog or paid subscription. Do not install local PySpark/Delta on platform. Fabric trial 60 days subject to tenant eligibility; a free license alone does not guarantee Lakehouse capacity. No Fabric capacity provisioning until availability is verified.

Two distinct deliverables: (1) migration/readback parity of published snapshots (47 tables: Bronze 1, Silver 21, Gold 25), source and target Delta versions mapped rather than asserted equal; (2) native platform transformation execution over synthetic sources using portable adapters (requires further engineering; local path/DeltaTable/FK driver bounded APIs not assumed serverless compatible). Do not label snapshot migration as native pipeline execution. Preserve Q04 governance and lineage as source evidence, target-specific evidence distinct. Scope dev synthetic dataset only; no real CDC connector, SLA or performance claim.

References verified 2026-12-06:
- https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
- https://docs.databricks.com/aws/en/compute/serverless/limitations
- https://docs.databricks.com/aws/en/volumes/
- https://learn.microsoft.com/en-us/fabric/get-started/fabric-trial
- https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-notebook-load-data
- https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-schemas

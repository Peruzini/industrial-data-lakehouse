# Architecture decision — DATA-02A

Use an open-source, locally reproducible core and optional managed-platform adapters. Source boundaries: ERP CSV, maintenance PostgreSQL, production REST, telemetry JSONL. Raw Bronze retains lineage and source metadata; Silver validates, deduplicates and applies ordered changes; Gold contains conformed dimensions and facts, then marts. Airflow orchestrates the same pipeline code, not a competing implementation.

## Compatibility baseline (candidate)

| Component | Selected |
|---|---|
| Python | 3.11 |
| Java | 17 |
| PySpark | 3.5.6 |
| Delta Spark | 3.3.2 |
| PostgreSQL | 16 |
| Airflow | 3.x, exact version deferred |
| Docker Compose | v2 |

Delta 3.3.x supports Spark 3.5.x per https://docs.delta.io/releases/ ; Spark installation https://spark.apache.org/docs/3.5.6/api/python/getting_started/install.html ; Delta distribution https://pypi.org/project/delta-spark/3.3.2/ . Direct pins are not a full transitive lock. Images use major tags, not immutable digests. The exact pairing must pass CI; no claim of latest or vulnerability-free dependencies. Use separate Airflow environment with its own official constraints when implemented.

Local disk and ephemeral CI only; no cloud account or paid subscription. Databricks Free Edition and Fabric trial are optional later integrations, subject to access and quotas. No proprietary runtime claim until executed in that platform.

## Technical invariants

Raw lineage fields: _source_system, _source_uri, _ingested_at, _batch_id, _record_hash, _schema_version, _pipeline_run_id, _source_sequence, _operation. Advance watermark only after successful persistence. Retry idempotently; ordered changes and logical deletes; historical SCD2 as-of joins with half-open validity ranges. Quarantine invalid records with rule and provenance. A Gold publication requires a quality gate per product. No claim of multi-table ACID; design publication manifests before implementing Gold.

# Orchestration — planned

Airflow DAG implementation follows DATA-06, after the source and Medallion interfaces stabilize. Keep Airflow dependencies in a separate pinned environment. Planned logical tasks: extract independent sources -> validate manifests -> Bronze -> Silver -> Gold -> product-specific quality gate -> publish. Per-source cursors advance only after verified persistence, not extraction. Retry only transient errors; permanent schema failures require correction. No deployed DAG or cloud service claimed.

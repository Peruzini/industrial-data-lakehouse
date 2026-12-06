"""Databricks-compatible managed table smoke check; explicit user-owned namespace."""
from industrial_lakehouse.platforms.managed_delta import publish_snapshot, read_version
from industrial_lakehouse.platforms.naming import qualified, snapshot_table


def smoke(spark, catalog, schema, run_key):
    if not schema.startswith("industrial_dev"):
        raise ValueError("dedicated industrial_dev schema required")
    ns = (catalog, schema)
    qualified(*ns)
    # Read-only check; do not provision a catalog or compute.
    spark.sql(f"SHOW TABLES IN {qualified(*ns)}").limit(1).collect()
    table = snapshot_table("bronze", "platform_smoke", run_key)
    frame = spark.sql("SELECT 1 AS id, CAST(12.34 AS DECIMAL(12,2)) AS amount, "
                      "DATE '2025-01-01' AS operational_date, "
                      "CAST(NULL AS STRING) AS note")
    result = publish_snapshot(spark, (*ns, table), frame, replay=True)
    observed = read_version(spark, (*ns, table), result["version"]).first()
    if observed["id"] != 1 or str(observed["amount"]) != "12.34" or observed["note"] is not None:
        raise ValueError("smoke type/value mismatch")
    return {**result, "check": "named_delta_smoke", "spark_version": spark.version,
            "scope": "synthetic_noncommercial", "catalog": catalog, "schema": schema}

# Databricks notebook source
# MAGIC %md
# MAGIC # TerraNova — SQL-native Serverless preflight
# COMMAND ----------
import json
import sys
from pathlib import Path

root = Path("/Workspace/Shared/terranova-w05-8c2c596/src")
sys.path.insert(0, str(root))
from industrial_lakehouse.platforms import managed_delta_sql, managed_delta, naming

for module in (managed_delta_sql, managed_delta, naming):
    if not Path(module.__file__).resolve().is_relative_to((root / "industrial_lakehouse").resolve()):
        raise RuntimeError("W05_UNEXPECTED_MODULE_ORIGIN")

phase = "initial"
def checkpoint(value):
    global phase
    phase = value
    print("W05_SQL_PHASE=" + value)

parts = ("workspace", "industrial_dev", "w05_smoke_bronze_platform_smoke")
try:
    frame = spark.sql("SELECT 1 AS id, CAST(12.34 AS DECIMAL(12,2)) AS amount, "
                      "DATE '2025-01-01' AS operational_date, CAST(NULL AS STRING) AS note")
    report = managed_delta_sql.publish_sql(spark, parts, frame, replay=True, checkpoint=checkpoint)
    checkpoint("typed_readback")
    row = managed_delta.read_version(spark, parts, report["version"]).first()
    if (row["id"] != 1 or str(row["amount"]) != "12.34"
            or str(row["operational_date"]) != "2025-01-01" or row["note"] is not None
            or report["count"] != 1):
        raise ValueError("typed readback mismatch")
    report.update({"check": "named_delta_smoke", "source_commit": "8c2c596bc6a466572a6a8d3cec3d67ea414f235f",
                   "catalog": "workspace", "schema": "industrial_dev",
                   "module_path_verified": True, "widget_independent": True,
                   "scope": "synthetic_noncommercial", "adapter": "SQL_CTAS",
                   "typed_readback": True})
except Exception as exc:
    # Explicit phase and error class only; no raw traceback in public evidence.
    raise RuntimeError("W05_SQL_FAILED_" + phase.upper() + "_" + type(exc).__name__) from exc
dbutils.notebook.exit(json.dumps(report, sort_keys=True))

# Databricks notebook source
# MAGIC %md
# MAGIC # TerraNova — Databricks Free Edition preflight
# MAGIC Run only with existing free, noncommercial serverless workspace.
# MAGIC Create a dedicated schema named industrial_dev in your existing writable catalog.
# MAGIC Import the Git repository at the exact W05 candidate; enter its absolute workspace path.
# COMMAND ----------
import json
import sys
from pathlib import Path

dbutils.widgets.text("repo_root", "")
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "industrial_dev")
dbutils.widgets.text("run_key", "w05_smoke")
dbutils.widgets.dropdown("execute", "NO", ["NO", "YES"])

# COMMAND ----------
if dbutils.widgets.get("execute") != "YES":
    raise ValueError("Set execute=YES only after verifying Free Edition and the target schema")
root = Path(dbutils.widgets.get("repo_root"))
if not root.is_absolute() or not (root / "src/industrial_lakehouse").is_dir():
    raise ValueError("absolute Git folder path required")
sys.path.insert(0, str(root / "src"))
from industrial_lakehouse.platforms.databricks import smoke

evidence = smoke(spark, dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"),
                 dbutils.widgets.get("run_key"))
print("W05_DATABRICKS_SMOKE=" + json.dumps(evidence, sort_keys=True))
# COMMAND ----------
# MAGIC %md
# MAGIC Save the JSON output and the actual workspace run evidence. Re-run with the same key
# MAGIC to verify unchanged Delta version. This is not the full Lakehouse migration.

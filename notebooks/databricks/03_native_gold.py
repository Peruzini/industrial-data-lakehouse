# Databricks notebook source
# MAGIC %md
# MAGIC # Native Gold from the migrated Silver snapshot
# MAGIC Use the same source artifact, namespace and migration report as notebook 02.
# MAGIC Native Bronze/Silver ingestion is not covered by this notebook.
# COMMAND ----------
import json
import sys
from pathlib import Path

for key, default in (("repo_root", ""), ("catalog", ""), ("schema", "industrial_dev"),
                     ("package_root", ""), ("manifest_sha256", ""),
                     ("migration_key", "q04_migrated"), ("native_key", "q05_native")):
    dbutils.widgets.text(key, default)
dbutils.widgets.dropdown("execute_free_only", "NO", ["NO", "YES"])
dbutils.widgets.dropdown("replay", "NO", ["NO", "YES"])
# COMMAND ----------
if dbutils.widgets.get("execute_free_only") != "YES":
    raise ValueError("Confirm Free Edition serverless and synthetic scope")
root = Path(dbutils.widgets.get("repo_root"))
if not root.is_absolute() or not (root / "src/industrial_lakehouse").is_dir():
    raise ValueError("absolute Git folder path required")
sys.path.insert(0, str(root / "src"))
from industrial_lakehouse.platforms.native_gold import run_native_gold
from industrial_lakehouse.platforms.controls import authorize_plan

authorize_plan("databricks", "FREE_EDITION", "SERVERLESS", synthetic_only=True,
               paid_resources=False, operator_confirmed=True, max_tables=25)
package = Path(dbutils.widgets.get("package_root"))
if not str(package).startswith("/Volumes/") or not package.is_dir():
    raise ValueError("existing UC volume required")
migration_key, native_key = dbutils.widgets.get("migration_key"), dbutils.widgets.get("native_key")
from industrial_lakehouse.platforms.naming import identifier
identifier(migration_key)
identifier(native_key)
migration = json.loads((package.parent / (migration_key + "-migration.json")).read_text())
report = run_native_gold(spark, package,
    (dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")),
    migration_key, native_key, migration, dbutils.widgets.get("manifest_sha256"),
    replay=dbutils.widgets.get("replay") == "YES")
(package.parent / (native_key + "-gold.json")).write_text(json.dumps(report, sort_keys=True, indent=2))
print("W05_DATABRICKS_NATIVE_GOLD=" + json.dumps(report, sort_keys=True))

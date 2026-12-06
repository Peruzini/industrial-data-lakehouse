# Databricks notebook source
# MAGIC %md
# MAGIC # TerraNova — migrate the certified 47-table snapshot
# MAGIC Existing Free Edition serverless workspace, dedicated writable industrial_dev schema
# MAGIC and volume required. Upload the contents of the CI snapshot artifact to the volume.
# MAGIC Do not install local Spark or Delta libraries.
# COMMAND ----------
import json
import sys
from pathlib import Path

for key, default in (("repo_root", ""), ("catalog", ""), ("schema", "industrial_dev"),
                     ("package_root", ""), ("manifest_sha256", ""), ("migration_key", "q04_migrated")):
    dbutils.widgets.text(key, default)
dbutils.widgets.dropdown("execute_free_only", "NO", ["NO", "YES"])
dbutils.widgets.dropdown("replay", "NO", ["NO", "YES"])
# COMMAND ----------
if dbutils.widgets.get("execute_free_only") != "YES":
    raise ValueError("Confirm Free Edition, serverless and noncommercial synthetic scope")
root = Path(dbutils.widgets.get("repo_root"))
if not root.is_absolute() or not (root / "src/industrial_lakehouse").is_dir():
    raise ValueError("absolute Git folder path required")
sys.path.insert(0, str(root / "src"))
from industrial_lakehouse.platforms.portable_snapshot import import_release
from industrial_lakehouse.platforms.controls import authorize_plan

authorize_plan("databricks", "FREE_EDITION", "SERVERLESS", synthetic_only=True,
               paid_resources=False, operator_confirmed=True)
package = Path(dbutils.widgets.get("package_root"))
if not str(package).startswith("/Volumes/") or not package.is_dir():
    raise ValueError("existing UC volume package directory required")
ns = (dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
spark.conf.set("spark.sql.session.timeZone", "UTC")
report = import_release(spark, package, str(package), ns,
                        dbutils.widgets.get("migration_key"),
                        dbutils.widgets.get("manifest_sha256"),
                        replay=dbutils.widgets.get("replay") == "YES")
# Write evidence to workspace volume, not to Git or managed table locations.
out = package.parent / (dbutils.widgets.get("migration_key") + "-migration.json")
if out.exists() and dbutils.widgets.get("replay") != "YES":
    raise ValueError("migration report already exists")
out.write_text(json.dumps(report, sort_keys=True, indent=2))
print("W05_DATABRICKS_MIGRATION=" + json.dumps(report, sort_keys=True))

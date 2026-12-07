# Databricks notebook source
# MAGIC %md
# MAGIC # TerraNova — Serverless API-04D1 preflight
# MAGIC Fixed, versioned workspace-files root; no widgets or current-directory dependency.
# MAGIC Only the dedicated synthetic smoke table may be created.
# COMMAND ----------
import json
import sys
from pathlib import Path

source_root = Path("/Workspace/Shared/terranova-w05-8c2c596/src")
module_root = source_root / "industrial_lakehouse"
required = ("__init__.py", "platforms/__init__.py", "platforms/databricks.py",
            "platforms/managed_delta.py", "platforms/naming.py")
if not all((module_root / name).is_file() for name in required):
    raise RuntimeError("W05_MODULE_PATH_UNAVAILABLE")
sys.path.insert(0, str(source_root))

from industrial_lakehouse.platforms import databricks, managed_delta, naming

for module in (databricks, managed_delta, naming):
    origin = Path(module.__file__).resolve()
    if not origin.is_relative_to(module_root.resolve()):
        raise RuntimeError("W05_UNEXPECTED_MODULE_ORIGIN")

evidence = databricks.smoke(spark, "workspace", "industrial_dev", "w05_smoke")
if (evidence["gate"] != "PASS" or evidence["count"] != 1
        or type(evidence["version"]) is not int or evidence["version"] < 0):
    raise RuntimeError("W05_SMOKE_EVIDENCE_INVALID")
evidence["module_path_verified"] = True
evidence["source_commit"] = "8c2c596bc6a466572a6a8d3cec3d67ea414f235f"
evidence["widget_independent"] = True
dbutils.notebook.exit(json.dumps(evidence, sort_keys=True))

# Databricks notebook source
# MAGIC %md
# MAGIC # TerraNova — isolated Spark SQL smoke
# MAGIC No repository modules, widgets, filesystem paths, temporary views or DataFrameWriter.
# COMMAND ----------
import json
import re

table = "`workspace`.`industrial_dev`.`w05_smoke_bronze_platform_smoke`"
phase = "select"
result = {"gate": "FAIL", "adapter": "ISOLATED_SQL", "table": table,
          "scope": "synthetic_noncommercial", "module_dependencies": 0}
try:
    if spark.sql("SELECT 1 AS probe").collect()[0]["probe"] != 1:
        raise ValueError("select probe mismatch")
    result["select_verified"] = True
    phase = "show_tables"
    rows = spark.sql("SHOW TABLES IN `workspace`.`industrial_dev`").collect()
    exists = any(row["tableName"] == "w05_smoke_bronze_platform_smoke" and not row["isTemporary"]
                 for row in rows)
    result["created"] = False
    if not exists:
        phase = "ctas"
        spark.sql(f"CREATE TABLE {table} USING DELTA AS SELECT 1 AS id, "
                  "CAST(12.34 AS DECIMAL(12,2)) AS amount, "
                  "DATE '2025-01-01' AS operational_date, CAST(NULL AS STRING) AS note").collect()
        result["created"] = True
    phase = "history"
    history = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()
    if len(history) != 1 or type(history[0]["version"]) is not int or history[0]["version"] < 0:
        raise ValueError("history mismatch")
    result["version"] = history[0]["version"]
    phase = "pinned_readback"
    readback = spark.sql(f"SELECT * FROM {table} VERSION AS OF {result['version']}")
    expected = [("id", "int"), ("amount", "decimal(12,2)"),
                ("operational_date", "date"), ("note", "string")]
    if [(f.name, f.dataType.simpleString()) for f in readback.schema.fields] != expected:
        raise ValueError("schema mismatch")
    rows = readback.limit(2).collect()
    if len(rows) != 1:
        raise ValueError("row count mismatch")
    row = rows[0]
    if (row["id"] != 1 or str(row["amount"]) != "12.34"
            or str(row["operational_date"]) != "2025-01-01" or row["note"] is not None):
        raise ValueError("value mismatch")
    result.update(gate="PASS", phase="complete", count=1, typed_readback=True,
                  columns=expected)
except Exception as exc:
    result["phase"] = phase
    result["exception_class"] = type(exc).__name__
    for key, method in (("error_condition", "getCondition"), ("error_class", "getErrorClass"),
                        ("sqlstate", "getSqlState")):
        try:
            value = getattr(exc, method)()
            if isinstance(value, str) and re.fullmatch(r"[A-Z0-9_.]{1,100}", value):
                result[key] = value
        except Exception:
            pass
    # Only known synthetic operation terms, never raw error message or stack.
    message = str(exc).lower()
    result["error_tags"] = [word for word in ("unsupported", "permission", "catalog",
        "schema", "delta", "connect", "quota", "serverless", "managed", "not found",
        "already exists", "storage", "location", "syntax", "history", "readback",
        "row count", "value mismatch", "mismatch", "disabled") if word in message]

dbutils.notebook.exit(json.dumps(result, sort_keys=True))

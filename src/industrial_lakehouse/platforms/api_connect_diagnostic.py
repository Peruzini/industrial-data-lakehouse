"""Read existing API-04D1 output only; identify allowlisted Spark calls and errors."""
import json
import os
import re
from pathlib import Path
from industrial_lakehouse.platforms.api_provision import Blocked, Client
from industrial_lakehouse.platforms.api_smoke import JOBS, TABLE

RUN = 675850960642225
CALLS = ("tableExists", "exceptAll", "saveAsTable", "DESCRIBE HISTORY", "VERSION AS OF",
         "SHOW TABLES", "spark.version", "publish_snapshot", "read_version", "equal_rows",
         "signature", "collect", "take", "first", "count", "spark.catalog",
         "spark.sql", "operational_date", "W05_MODULE_PATH_UNAVAILABLE",
         "W05_UNEXPECTED_MODULE_ORIGIN", "dbutils.notebook.exit")
ERRORS = ("JVM_ATTRIBUTE_NOT_SUPPORTED", "NOT_IMPLEMENTED", "UNSUPPORTED_FEATURE",
          "NOT_SUPPORTED_WITH_SERVERLESS", "UNSUPPORTED_OPERATION", "UNSUPPORTED_DATATYPE",
          "PARSE_SYNTAX_ERROR", "TABLE_OR_VIEW_NOT_FOUND", "UC_COMMAND_NOT_SUPPORTED",
          "PySparkNotImplementedError", "PySparkAttributeError", "AnalysisException",
          "SparkConnectGrpcException", "NotImplementedError", "UnsupportedOperationException",
          "AttributeError", "TypeError", "ValueError", "RuntimeError")


def classify(output):
    msg = "\n".join(str(output.get(k, "")) for k in ("error", "error_trace"))
    last = str(output.get("error", ""))
    # Never emit raw error text: only known method names and error identifiers.
    codes = sorted(set(re.findall(r"\[([A-Z][A-Z0-9_]{2,79})\]", msg)))
    codes = [code for code in codes if any(x in code for x in
             ("NOT_SUPPORTED", "UNSUPPORTED", "NOT_IMPLEMENTED", "SYNTAX_ERROR",
              "TABLE_OR_VIEW_NOT_FOUND", "JVM_ATTRIBUTE", "CONNECT"))]
    return {"error_codes": codes[:10],
            "known_errors": [x for x in ERRORS if x in msg],
            "error_message_calls": [x for x in CALLS if x.lower() in last.lower()],
            "trace_calls": [x for x in CALLS if x.lower() in msg.lower()],
            "mentions_serverless": "serverless" in msg.lower(),
            "mentions_rdd": bool(re.search(r"\brdd\b", msg, re.I)),
            "mentions_jvm": bool(re.search(r"\bjvm\b|_jdf|_jvm", msg, re.I)),
            "mentions_catalog": "catalog" in msg.lower()}


def main():
    report = {"status": "BLOCKED", "databricks_run_id": RUN, "remote_writes": 0}
    client = None
    try:
        client = Client(os.environ.get("DATABRICKS_HOST", ""), os.environ.get("DATABRICKS_TOKEN", ""))
        run = client.call("GET", JOBS + "get", {"run_id": RUN})
        report["tasks"] = []
        for task in run.get("tasks", [])[:2]:
            tid = task.get("run_id")
            if type(tid) is int:
                result = classify(client.call("GET", JOBS + "get-output", {"run_id": tid}))
                report["tasks"].append({"task_run_id": tid, **result})
        table = client.call("GET", "/api/2.1/unity-catalog/tables/" + TABLE, missing=True)
        report["table_exists"] = table is not None
        if table:
            report["table_is_managed_delta"] = (table.get("table_type") == "MANAGED"
                                                and table.get("data_source_format") == "DELTA")
        report["status"] = "DIAGNOSED"
    except (Blocked, ValueError, OSError) as exc:
        report["reason"] = str(exc) if isinstance(exc, Blocked) else "CONFIG_OR_RESPONSE_ERROR"
    report["requests"] = client.requests if client else 0
    (Path(os.environ.get("RUNNER_TEMP", ".")) / "api04d2-diagnosis.json").write_text(
        json.dumps(report, indent=2, sort_keys=True))
    print("DATA_W05_API04D2_DIAG=" + json.dumps(report, sort_keys=True))
    return 0 if report["status"] == "DIAGNOSED" else 1


if __name__ == "__main__":
    raise SystemExit(main())

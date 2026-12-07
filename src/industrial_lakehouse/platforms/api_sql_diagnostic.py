"""Read-only precise diagnosis of the existing SQL smoke; public safe evidence only."""
import json
import os
import re
from pathlib import Path

from industrial_lakehouse.platforms.api_provision import Blocked, Client
from industrial_lakehouse.platforms.api_smoke import JOBS, TABLE

RUN = 283287771382136
TERMS = {
    "import_error": r"ImportError|cannot import name",
    "module_not_found": r"ModuleNotFoundError|No module named",
    "managed_delta_sql": r"managed_delta_sql",
    "managed_delta": r"managed_delta",
    "module_origin": r"W05_UNEXPECTED_MODULE_ORIGIN",
    "module_path": r"W05_MODULE_PATH_UNAVAILABLE",
    "attribute_error": r"AttributeError",
    "name_error": r"NameError",
    "type_error": r"TypeError",
    "runtime_error": r"RuntimeError",
    "syntax_error": r"SyntaxError|IndentationError",
    "value_error": r"ValueError",
    "file_not_found": r"FileNotFoundError",
    "permission": r"permission|access.denied|forbidden",
    "unsupported": r"unsupported|not supported|not implemented",
    "quota": r"quota|capacity.limit|resource.limit",
    "serverless": r"serverless",
    "workspace_files": r"workspace.file|file.system",
    "connect": r"Spark.Connect|SparkConnect",
    "temporary_view": r"createOrReplaceTempView|dropTempView|temporary view",
    "ctas": r"CREATE TABLE|USING DELTA|CTAS",
    "show_tables": r"SHOW TABLES",
    "history": r"DESCRIBE HISTORY",
    "read_version": r"VERSION AS OF|read_version",
    "equal_rows": r"equal_rows|exceptAll",
    "path": r"sys.path|Path\(|is_relative_to|__file__|\.resolve\(",
    "dbutils": r"dbutils|notebook.exit",
    "spark": r"\bspark\b",
    "phase_error": r"W05_SQL_FAILED_[A-Z_]+",
    "parse": r"PARSE_SYNTAX|ParseException",
    "catalog": r"catalog|Unity Catalog",
    "failed_to_load": r"failed to load|cannot load|unable to load",
}
SAFE_CLASS = re.compile(r"\b(?:ModuleNotFoundError|ImportError|AttributeError|NameError|TypeError|"
                        r"RuntimeError|ValueError|FileNotFoundError|PermissionError|SyntaxError|"
                        r"IndentationError|AnalysisException|SparkConnectGrpcException|"
                        r"PySparkNotImplementedError|UnsupportedOperationException|ParseException)\b")
PHASE = re.compile(r"W05_SQL_FAILED_(?:INITIAL|EXISTS|TEMPORARY_VIEW|CTAS|HISTORY|READ_VERSION|"
                   r"EQUAL_ROWS|COUNT|TYPED_READBACK)_[A-Za-z]+")
CODE = re.compile(r"\[([A-Z][A-Z0-9_]{2,79})\]")


def tags(value):
    return sorted(k for k, pattern in TERMS.items() if re.search(pattern, value, re.I))


def classify(output):
    message = output.get("error", "")
    trace = output.get("error_trace", "")
    message = message if isinstance(message, str) else ""
    trace = trace if isinstance(trace, str) else ""
    raw = re.sub(r"\x1b\[[0-9;]*m", "", message + "\n" + trace)
    lines = [line for line in raw.splitlines() if line.strip()]
    # Emit only vocabulary from the known source and exception class, never raw text.
    tail = "\n".join(lines[-12:])
    return {"message_tags": tags(message), "trace_tags": tags(trace),
            "last_lines_tags": tags(tail),
            "exception_classes": sorted(set(SAFE_CLASS.findall(raw))),
            "terminal_exception_classes": sorted(set(SAFE_CLASS.findall(tail))),
            "phase_markers": sorted(set(PHASE.findall(raw))),
            "error_codes": sorted(set(c for c in CODE.findall(raw) if any(
                part in c for part in ("UNSUPPORTED", "NOT_SUPPORTED", "NOT_FOUND",
                "PERMISSION", "SYNTAX", "INVALID", "CONNECT", "QUOTA"))))[:15],
            "message_length": len(message), "trace_length": len(trace),
            "source_lines": [int(n) for n in re.findall(
                r"(?:managed_delta_sql\.py|01_managed_smoke_api04d2\.py)[^\n]{0,40}?line (\d+)",
                raw)][:10]}


def main():
    report = {"status": "BLOCKED", "databricks_run_id": RUN, "remote_writes": 0}
    client = None
    try:
        client = Client(os.environ.get("DATABRICKS_HOST", ""),
                        os.environ.get("DATABRICKS_TOKEN", ""))
        run = client.call("GET", JOBS + "get", {"run_id": RUN})
        report["tasks"] = []
        for task in run.get("tasks", [])[:2]:
            tid = task.get("run_id")
            if type(tid) is int:
                report["tasks"].append({"task_run_id": tid, **classify(
                    client.call("GET", JOBS + "get-output", {"run_id": tid}))})
        table = client.call("GET", "/api/2.1/unity-catalog/tables/" + TABLE, missing=True)
        report["table_exists"] = table is not None
        report["status"] = "DIAGNOSED"
    except (Blocked, ValueError, OSError) as exc:
        report["reason"] = str(exc) if isinstance(exc, Blocked) else "CONFIG_OR_RESPONSE_ERROR"
    report["requests"] = client.requests if client else 0
    (Path(os.environ.get("RUNNER_TEMP", ".")) / "api04d2-sql-diagnostic.json").write_text(
        json.dumps(report, indent=2, sort_keys=True))
    print("DATA_W05_SQL_DIAG=" + json.dumps(report, sort_keys=True))
    return 0 if report["status"] == "DIAGNOSED" else 1


if __name__ == "__main__":
    raise SystemExit(main())

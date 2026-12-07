"""API-04D3: prior error classification and one standalone SQL run."""
import datetime as dt
import json
import os
from pathlib import Path
import re
import time

from industrial_lakehouse.platforms.api_provision import Blocked, Client, ROOT, ensure_object
from industrial_lakehouse.platforms.api_smoke import JOBS, TABLE

PREVIOUS = 283287771382136
SOURCE = Path("notebooks/databricks/01_managed_smoke_api04d3.py")
NOTEBOOK = ROOT + "/notebooks/databricks/01_managed_smoke_api04d3"
TASK = "isolated_sql"
PHASES = {"select", "show_tables", "ctas", "history", "pinned_readback", "complete"}
COLUMNS = [["id", "int"], ["amount", "decimal(12,2)"],
           ["operational_date", "date"], ["note", "string"]]
SAFE_WORDS = set(("error exception failed failure import cannot could not no module named "
    "from in to the a an is was of for and or with while executing execution notebook "
    "python spark connect serverless delta managed_delta managed_delta_sql industrial_lakehouse "
    "platforms path file found load loading attribute name value type unsupported operation "
    "permission denied syntax invalid unexpected origin missing supported does exist "
    "traceback most recent call last line package installed cannotimportname "
    "modulenotfounderror importerror attributeerror nameerror typeerror valueerror runtimeerror "
    "syntaxerror permissionerror filenotfounderror analysisexception sparkconnectgrpcexception "
    "pythonexception exception py4jjavaerror unsupportedoperationexception "
    "pyspaknotimplementederror pysparknotimplementederror "
    "saveastable publish_snapshot publish_sql tableexists createorreplacetempview "
    "dropTempView show tables create table history version as select read_version equal_rows "
    "relative partially initialized circular due likely issue module object has no attribute "
    "kernel interpreter environment workspace resource quota exceeded internal client "
    "command statement cell canceled timeout terminated result").lower().split())


def safe_error_words(message):
    """Allowlisted word sequence only, no arbitrary text, paths, identifiers or numbers."""
    clean = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", message)
    tokens = re.findall(r"[A-Za-z_][A-Za-z_0-9]*", clean.lower())
    result = []
    for word in tokens:
        token = word if word in SAFE_WORDS else "[redacted]"
        if token != "[redacted]" or not result or result[-1] != token:
            result.append(token)
    return " ".join(result[:80])


def previous_diagnosis(client):
    run = client.call("GET", JOBS + "get", {"run_id": PREVIOUS})
    reports = []
    for task in run.get("tasks", [])[:2]:
        tid = task.get("run_id")
        if type(tid) is int:
            out = client.call("GET", JOBS + "get-output", {"run_id": tid})
            message = out.get("error", "")
            trace = out.get("error_trace", "")
            message = message if isinstance(message, str) else ""
            trace = trace if isinstance(trace, str) else ""
            lines = [line for line in trace.splitlines() if line.strip()]
            reports.append({"task_run_id": tid, "error_vocabulary": safe_error_words(message),
                            "trace_tail_vocabulary": safe_error_words("\n".join(lines[-4:])),
                            "error_present": bool(message), "trace_present": bool(trace)})
    return reports


def payload():
    return {"run_name": "TerraNova API04D3 standalone SQL smoke",
            "idempotency_token": "terranova-w05-api04d3-isolated-sql-v1",
            "timeout_seconds": 480,
            "tasks": [{"task_key": TASK, "timeout_seconds": 420, "max_retries": 0,
                       "notebook_task": {"notebook_path": NOTEBOOK, "source": "WORKSPACE"}}]}


def validate_output(output):
    try:
        value = json.loads(output["notebook_output"]["result"])
    except (KeyError, ValueError, TypeError):
        raise Blocked("MISSING_STRUCTURED_OUTPUT") from None
    if not isinstance(value, dict) or value.get("adapter") != "ISOLATED_SQL":
        raise Blocked("INVALID_STRUCTURED_OUTPUT")
    return value


def safe_failure(value):
    info = {"phase": value.get("phase") if value.get("phase") in PHASES else "unknown"}
    for key in ("exception_class", "error_condition", "error_class", "sqlstate"):
        val = value.get(key)
        if isinstance(val, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_.]{0,99}|[0-9A-Z]{5}", val):
            info[key] = val
    info["select_verified"] = value.get("select_verified") is True
    allowed = {"unsupported", "permission", "catalog", "schema", "delta", "connect", "quota",
               "serverless", "managed", "not found", "already exists", "storage", "location",
               "syntax", "history", "readback", "row count", "value mismatch", "mismatch", "disabled"}
    info["error_tags"] = [x for x in value.get("error_tags", []) if isinstance(x, str) and x in allowed]
    return info


def execute(client, report, *, sleep=time.sleep, polls=100):
    report["stage"] = "previous_diagnosis"
    report["previous_diagnosis"] = previous_diagnosis(client)
    report["stage"] = "deploy_isolated_notebook"
    report["notebook"] = ensure_object(client, NOTEBOOK, SOURCE.read_bytes(), True)
    report["stage"] = "submit"
    run_id = client.call("POST", JOBS + "submit", payload=payload()).get("run_id")
    if type(run_id) is not int or run_id <= 0:
        raise Blocked("INVALID_RUN_ID")
    report["databricks_run_id"] = run_id
    print("API04D3_RUN_ID=" + str(run_id), flush=True)
    report["stage"] = "poll"
    for _ in range(polls):
        run = client.call("GET", JOBS + "get", {"run_id": run_id})
        state = run.get("state", {})
        if state.get("life_cycle_state") in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            tasks = run.get("tasks", [])
            report["task_count"] = len(tasks)
            report["job_success"] = state.get("result_state") == "SUCCESS"
            matches = [t for t in tasks if t.get("task_key") == TASK
                       and t.get("state", {}).get("result_state") == "SUCCESS"]
            if not report["job_success"] or len(matches) != 1:
                report["job_failure"] = []
                for task in tasks[:2]:
                    tid = task.get("run_id")
                    if type(tid) is int:
                        out = client.call("GET", JOBS + "get-output", {"run_id": tid})
                        report["job_failure"].append({"task_run_id": tid,
                            "error_vocabulary": safe_error_words(str(out.get("error", ""))),
                            "trace_tail_vocabulary": safe_error_words(
                                "\n".join(str(out.get("error_trace", "")).splitlines()[-4:]))})
                raise Blocked("DATABRICKS_RUN_NOT_SUCCESS")
            tid = matches[0].get("run_id")
            if type(tid) is not int:
                raise Blocked("INVALID_TASK_ID")
            report["task_run_id"] = tid
            break
        sleep(5)
    else:
        raise Blocked("POLL_LIMIT_RUN_MAY_BE_ACTIVE")
    report["stage"] = "structured_output"
    value = validate_output(client.call("GET", JOBS + "get-output", {"run_id": tid}))
    if value.get("gate") != "PASS":
        report["sql_failure"] = safe_failure(value)
        raise Blocked("ISOLATED_SQL_FAILED")
    if (value.get("scope") != "synthetic_noncommercial" or value.get("module_dependencies") != 0
            or value.get("select_verified") is not True or value.get("typed_readback") is not True
            or value.get("count") != 1 or value.get("columns") != COLUMNS
            or type(value.get("created")) is not bool
            or type(value.get("version")) is not int or value["version"] < 0
            or value.get("table") != "`workspace`.`industrial_dev`.`w05_smoke_bronze_platform_smoke`"):
        raise Blocked("SQL_EVIDENCE_MISMATCH")
    report["stage"] = "verify_uc"
    table = client.call("GET", "/api/2.1/unity-catalog/tables/" + TABLE)
    if (table.get("full_name") != TABLE or table.get("table_type") != "MANAGED"
            or table.get("data_source_format") != "DELTA"):
        raise Blocked("DELTA_METADATA_MISMATCH")
    cols = [(c.get("name"), c.get("type_name")) for c in table.get("columns", [])]
    if cols != [("id", "INT"), ("amount", "DECIMAL"), ("operational_date", "DATE"),
                ("note", "STRING")]:
        raise Blocked("DELTA_COLUMNS_MISMATCH")
    amount = table["columns"][1]
    if amount.get("type_precision") != 12 or amount.get("type_scale") != 2:
        raise Blocked("DECIMAL_METADATA_MISMATCH")
    report.update(stage="complete", status="PASS", table=TABLE, table_type="MANAGED",
                  format="DELTA", version=value["version"], count=1, created=value["created"],
                  select_verified=True, typed_readback=True, module_dependencies=0,
                  columns=cols, decimal_precision=12, decimal_scale=2)


def main():
    report = {"status": "BLOCKED", "stage": "configuration",
              "scope": "isolated_synthetic_sql_smoke", "paid_resources_authorized": False,
              "original_modules_overwritten": False, "package_transferred": False}
    client = None
    try:
        client = Client(os.environ.get("DATABRICKS_HOST", ""), os.environ.get("DATABRICKS_TOKEN", ""))
        execute(client, report)
    except Blocked as exc:
        report["reason"] = str(exc)
    except (ValueError, OSError, TypeError, KeyError):
        report["reason"] = "CONFIG_OR_RESPONSE_ERROR"
    report.update({"requests": client.requests if client else 0,
                   "post_requests": client.writes if client else 0,
                   "commit": os.environ.get("GITHUB_SHA", "local"),
                   "run_id": os.environ.get("GITHUB_RUN_ID", "local"),
                   "utc": dt.datetime.now(dt.timezone.utc).isoformat()})
    (Path(os.environ.get("RUNNER_TEMP", ".")) / "api04d3-evidence.json").write_text(
        json.dumps(report, indent=2, sort_keys=True))
    print("DATA_W05_API04D3=" + json.dumps(report, sort_keys=True), flush=True)
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())

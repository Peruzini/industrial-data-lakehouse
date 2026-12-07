"""Deploy additive SQL adapter and run the versioned SQL smoke once."""
import datetime as dt
import json
import os
from pathlib import Path
import re
import time

from industrial_lakehouse.platforms.api_provision import Blocked, Client, ROOT, ensure_object
from industrial_lakehouse.platforms.api_smoke import JOBS, TABLE
from industrial_lakehouse.platforms.api_smoke_repair import validate_output

MODULE = Path("src/industrial_lakehouse/platforms/managed_delta_sql.py")
SOURCE = Path("notebooks/databricks/01_managed_smoke_api04d2.py")
NOTEBOOK = ROOT + "/notebooks/databricks/01_managed_smoke_api04d2"
TASK = "delta_smoke_sql_ctas"
PHASES = ("INITIAL", "EXISTS", "TEMPORARY_VIEW", "CTAS", "HISTORY",
          "READ_VERSION", "EQUAL_ROWS", "COUNT", "TYPED_READBACK")


def payload():
    return {"run_name": "TerraNova W05 API04D2 SQL CTAS",
            "idempotency_token": "terranova-w05-api04d2-sql-ctas-v1", "timeout_seconds": 480,
            "tasks": [{"task_key": TASK, "timeout_seconds": 420, "max_retries": 0,
                       "notebook_task": {"notebook_path": NOTEBOOK, "source": "WORKSPACE"}}]}


def diagnostic(output):
    message = "\n".join(str(output.get(k, "")) for k in ("error", "error_trace"))
    phases = [p for p in PHASES if "W05_SQL_FAILED_" + p + "_" in message]
    codes = sorted(set(re.findall(r"\[([A-Z][A-Z0-9_]{2,79})\]", message)))
    allowed = ("UNSUPPORTED", "NOT_SUPPORTED", "NOT_IMPLEMENTED", "PERMISSION",
               "PARSE_SYNTAX", "TABLE_OR_VIEW_NOT_FOUND", "CONNECT", "ALREADY_EXISTS")
    return {"phases": phases, "codes": [c for c in codes if any(a in c for a in allowed)][:10]}


def execute(client, report, *, sleep=time.sleep, polls=100):
    report["stage"] = "deploy_adapter"
    report["adapter_file"] = ensure_object(client, ROOT + "/" + str(MODULE),
                                           MODULE.read_bytes(), False)
    report["stage"] = "deploy_notebook"
    report["notebook"] = ensure_object(client, NOTEBOOK, SOURCE.read_bytes(), True)
    report["stage"] = "submit"
    run_id = client.call("POST", JOBS + "submit", payload=payload()).get("run_id")
    if type(run_id) is not int or run_id <= 0:
        raise Blocked("INVALID_RUN_ID")
    report["databricks_run_id"] = run_id
    print("API04D2_RUN_ID=" + str(run_id), flush=True)
    report["stage"] = "poll"
    for _ in range(polls):
        run = client.call("GET", JOBS + "get", {"run_id": run_id})
        state = run.get("state", {})
        if state.get("life_cycle_state") in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            tasks = run.get("tasks", [])
            report["task_count"] = len(tasks)
            report["result_state"] = state.get("result_state")
            if state.get("result_state") != "SUCCESS":
                report["diagnostics"] = []
                for task in tasks[:2]:
                    tid = task.get("run_id")
                    if type(tid) is int:
                        try:
                            report["diagnostics"].append(diagnostic(client.call(
                                "GET", JOBS + "get-output", {"run_id": tid})))
                        except Blocked as exc:
                            report["diagnostics"].append({"status": str(exc)})
                raise Blocked("DATABRICKS_RUN_NOT_SUCCESS")
            matches = [t for t in tasks if t.get("task_key") == TASK
                       and t.get("state", {}).get("result_state") == "SUCCESS"]
            if len(matches) != 1 or type(matches[0].get("run_id")) is not int:
                raise Blocked("TASK_MISMATCH")
            tid = matches[0]["run_id"]
            report["task_run_id"] = tid
            break
        sleep(5)
    else:
        raise Blocked("POLL_LIMIT_RUN_MAY_BE_ACTIVE")
    report["stage"] = "notebook_output"
    output = client.call("GET", JOBS + "get-output", {"run_id": tid})
    report.update(validate_output(output))
    value = json.loads(output["notebook_output"]["result"])
    if value.get("adapter") != "SQL_CTAS" or value.get("typed_readback") is not True:
        raise Blocked("SQL_EVIDENCE_MISMATCH")
    report["stage"] = "verify_delta"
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
    report.update({"stage": "complete", "status": "PASS", "table": TABLE,
                   "format": "DELTA", "table_type": "MANAGED", "columns": cols,
                   "adapter": "SQL_CTAS", "typed_readback": True})


def main():
    report = {"status": "BLOCKED", "stage": "configuration", "paid_resources_authorized": False,
              "original_modules_overwritten": False, "scope": "one_synthetic_table_sql_ctas"}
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
    (Path(os.environ.get("RUNNER_TEMP", ".")) / "api04d2-evidence.json").write_text(
        json.dumps(report, indent=2, sort_keys=True))
    print("DATA_W05_API04D2=" + json.dumps(report, sort_keys=True), flush=True)
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())

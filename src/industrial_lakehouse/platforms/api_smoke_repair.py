"""API-04D1: fixed-path notebook, one bounded serverless run, structured output."""
import datetime as dt
import json
import os
from pathlib import Path
import time

from industrial_lakehouse.platforms.api_provision import Blocked, Client, ROOT, ensure_object
from industrial_lakehouse.platforms.api_smoke import JOBS, TABLE
from industrial_lakehouse.platforms.api_smoke_diagnostic import summarize

PIN = "8c2c596bc6a466572a6a8d3cec3d67ea414f235f"
NOTEBOOK = ROOT + "/notebooks/databricks/01_managed_smoke_api04d1"
SOURCE = Path("notebooks/databricks/01_managed_smoke_api04d1.py")
MODULES = ("__init__.py", "platforms/__init__.py", "platforms/databricks.py",
           "platforms/managed_delta.py", "platforms/naming.py")
TOKEN = "terranova-w05-api04d1-8c2c596-fixed-path"
TASK = "delta_smoke_fixed_path"


def payload():
    return {"run_name": "TerraNova W05 API04D1 fixed-path Delta preflight",
            "idempotency_token": TOKEN, "timeout_seconds": 480,
            "tasks": [{"task_key": TASK, "timeout_seconds": 420, "max_retries": 0,
                       "notebook_task": {"notebook_path": NOTEBOOK, "source": "WORKSPACE"}}]}


def validate_output(data):
    if not isinstance(data, dict):
        raise Blocked("INVALID_NOTEBOOK_OUTPUT")
    out = data.get("notebook_output", {})
    try:
        value = json.loads(out["result"])
    except (KeyError, TypeError, ValueError):
        raise Blocked("MISSING_NOTEBOOK_RESULT") from None
    if not isinstance(value, dict):
        raise Blocked("INVALID_NOTEBOOK_RESULT")
    if (value.get("gate") != "PASS" or value.get("count") != 1
            or value.get("check") != "named_delta_smoke"
            or value.get("source_commit") != PIN
            or value.get("module_path_verified") is not True
            or value.get("widget_independent") is not True
            or value.get("catalog") != "workspace"
            or value.get("schema") != "industrial_dev"
            or value.get("table") != "`workspace`.`industrial_dev`.`w05_smoke_bronze_platform_smoke`"
            or type(value.get("version")) is not int or value["version"] < 0
            or type(value.get("created")) is not bool
            or value.get("scope") != "synthetic_noncommercial"):
        raise Blocked("NOTEBOOK_EVIDENCE_MISMATCH")
    return {"version": value["version"], "count": value["count"],
            "created": value["created"], "module_path_verified": True,
            "widget_independent": True, "notebook_readback": "PASS"}


def execute(client, report, source, *, sleep=time.sleep, polls=100):
    report["stage"] = "verify_module_objects"
    for name in MODULES:
        state = client.call("GET", "/api/2.0/workspace/get-status",
                            {"path": ROOT + "/src/industrial_lakehouse/" + name})
        if state.get("object_type") != "FILE":
            raise Blocked("MODULE_NOT_WORKSPACE_FILE")
    report["module_files_verified"] = len(MODULES)
    report["stage"] = "deploy_repaired_notebook"
    report["notebook"] = ensure_object(client, NOTEBOOK, source, True)
    report["stage"] = "submit"
    run_id = client.call("POST", JOBS + "submit", payload=payload()).get("run_id")
    if type(run_id) is not int or run_id <= 0:
        raise Blocked("INVALID_RUN_ID")
    report["databricks_run_id"] = run_id
    print("API04D1_RUN_ID=" + str(run_id), flush=True)
    report["stage"] = "poll"
    for _ in range(polls):
        run = client.call("GET", JOBS + "get", {"run_id": run_id})
        state = run.get("state", {})
        life = state.get("life_cycle_state")
        if life in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            report["run"] = summarize(run)
            tasks = run.get("tasks", [])
            report["task_count"] = len(tasks)
            if state.get("result_state") != "SUCCESS":
                report["task_diagnostics"] = []
                for task in tasks[:2]:
                    info = summarize(task)
                    tid = task.get("run_id")
                    if type(tid) is int:
                        info["task_run_id"] = tid
                        try:
                            info["output"] = summarize(client.call(
                                "GET", JOBS + "get-output", {"run_id": tid}))
                        except Blocked as exc:
                            info["output_status"] = str(exc)
                    report["task_diagnostics"].append(info)
                raise Blocked("DATABRICKS_RUN_NOT_SUCCESS")
            if len(tasks) != 1 or tasks[0].get("task_key") != TASK:
                raise Blocked("TASK_MISMATCH")
            task = tasks[0]
            tid = task.get("run_id")
            if type(tid) is not int or task.get("state", {}).get("result_state") != "SUCCESS":
                raise Blocked("TASK_NOT_SUCCESS")
            report["task_run_id"] = tid
            break
        sleep(5)
    else:
        raise Blocked("POLL_LIMIT_RUN_MAY_BE_ACTIVE")
    report["stage"] = "notebook_output"
    report.update(validate_output(client.call("GET", JOBS + "get-output", {"run_id": tid})))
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
                   "decimal_precision": 12, "decimal_scale": 2})


def main():
    report = {"status": "BLOCKED", "stage": "configuration", "source_commit": PIN,
              "scope": "one_synthetic_table_fixed_workspace_path",
              "paid_resources_authorized": False, "original_notebooks_overwritten": False}
    client = None
    try:
        client = Client(os.environ.get("DATABRICKS_HOST", ""),
                        os.environ.get("DATABRICKS_TOKEN", ""))
        execute(client, report, SOURCE.read_bytes())
    except Blocked as exc:
        report["reason"] = str(exc)
    except (ValueError, OSError, TypeError, KeyError):
        report["reason"] = "CONFIG_OR_RESPONSE_ERROR"
    report.update({"requests": client.requests if client else 0,
                   "post_requests": client.writes if client else 0,
                   "commit": os.environ.get("GITHUB_SHA", "local"),
                   "run_id": os.environ.get("GITHUB_RUN_ID", "local"),
                   "utc": dt.datetime.now(dt.timezone.utc).isoformat()})
    (Path(os.environ.get("RUNNER_TEMP", ".")) / "api04d1-evidence.json").write_text(
        json.dumps(report, indent=2, sort_keys=True))
    print("DATA_W05_API04D1=" + json.dumps(report, sort_keys=True), flush=True)
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())

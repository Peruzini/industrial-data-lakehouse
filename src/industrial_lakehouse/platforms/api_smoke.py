"""API-04: one bounded serverless notebook run; verify managed Delta metadata."""
import datetime as dt
import json
import os
from pathlib import Path
import time

from industrial_lakehouse.platforms.api_provision import Blocked, Client, ROOT, SCHEMA

JOBS = "/api/2.2/jobs/runs/"
TABLE = SCHEMA + ".w05_smoke_bronze_platform_smoke"
RUN_TOKEN = "terranova-w05-api04-8c2c596-first-smoke"
NOTEBOOK = ROOT + "/notebooks/databricks/01_managed_smoke"


def payload():
    return {
        "run_name": "TerraNova W05 API04 synthetic Delta preflight",
        "idempotency_token": RUN_TOKEN,
        "timeout_seconds": 480,
        "tasks": [{
            "task_key": "delta_smoke",
            "timeout_seconds": 420,
            "max_retries": 0,
            "notebook_task": {
                "notebook_path": NOTEBOOK,
                "source": "WORKSPACE",
                "base_parameters": {
                    "repo_root": "/Workspace" + ROOT,
                    "catalog": "workspace", "schema": "industrial_dev",
                    "run_key": "w05_smoke", "execute": "YES",
                },
            },
        }],
    }


def execute(client, report, *, sleep=time.sleep, polls=100):
    report["stage"] = "preflight"
    notebook = client.call("GET", "/api/2.0/workspace/get-status",
                           {"path": NOTEBOOK})
    if notebook.get("object_type") != "NOTEBOOK" or notebook.get("language") != "PYTHON":
        raise Blocked("NOTEBOOK_MISMATCH")
    # No cluster specification: Databricks selects serverless for notebook task.
    report["stage"] = "submit"
    submitted = client.call("POST", JOBS + "submit", payload=payload())
    run_id = submitted.get("run_id")
    if type(run_id) is not int or run_id <= 0:
        raise Blocked("INVALID_RUN_ID")
    report["databricks_run_id"] = run_id
    report["stage"] = "poll"
    for _ in range(polls):
        run = client.call("GET", JOBS + "get", {"run_id": run_id})
        state = run.get("state", {})
        life = state.get("life_cycle_state")
        outcome = state.get("result_state")
        report["lifecycle"] = life if life in {
            "PENDING", "RUNNING", "TERMINATING", "TERMINATED", "SKIPPED",
            "INTERNAL_ERROR", "QUEUED", "BLOCKED", "WAITING_FOR_RETRY"
        } else "UNKNOWN"
        if life in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            report["result_state"] = outcome if outcome in {
                "SUCCESS", "FAILED", "TIMEDOUT", "CANCELED", "MAXIMUM_CONCURRENT_RUNS_REACHED"
            } else "OTHER"
            if outcome != "SUCCESS":
                tasks = run.get("tasks", [])
                if len(tasks) == 1 and type(tasks[0].get("run_id")) is int:
                    report["task_run_id"] = tasks[0]["run_id"]
                raise Blocked("DATABRICKS_RUN_NOT_SUCCESS")
            tasks = run.get("tasks", [])
            if len(tasks) != 1 or tasks[0].get("task_key") != "delta_smoke":
                raise Blocked("TASK_MISMATCH")
            task = tasks[0]
            if task.get("state", {}).get("result_state") != "SUCCESS":
                raise Blocked("TASK_NOT_SUCCESS")
            report["task_run_id"] = task.get("run_id")
            report["execution_duration_ms"] = task.get("execution_duration")
            break
        sleep(5)
    else:
        raise Blocked("POLL_LIMIT_RUN_MAY_BE_ACTIVE")
    report["stage"] = "verify_delta"
    table = client.call("GET", "/api/2.1/unity-catalog/tables/" + TABLE)
    if (table.get("full_name") != TABLE or table.get("table_type") != "MANAGED"
            or table.get("data_source_format") != "DELTA"):
        raise Blocked("DELTA_METADATA_MISMATCH")
    columns = [(c.get("name"), c.get("type_name")) for c in table.get("columns", [])]
    expected = [("id", "INT"), ("amount", "DECIMAL"), ("operational_date", "DATE"),
                ("note", "STRING")]
    if columns != expected:
        raise Blocked("DELTA_COLUMNS_MISMATCH")
    amount = table["columns"][1]
    if amount.get("type_precision") != 12 or amount.get("type_scale") != 2:
        raise Blocked("DECIMAL_METADATA_MISMATCH")
    report.update({"stage": "complete", "status": "PASS", "table": TABLE,
                   "format": "DELTA", "table_type": "MANAGED", "columns": columns,
                   "decimal_precision": 12, "decimal_scale": 2,
                   "notebook_value_readback": "SUCCESS_VIA_PINNED_NOTEBOOK_ASSERTIONS",
                   "version_independently_observed": False})


def main():
    report = {"status": "BLOCKED", "stage": "configuration",
              "source_commit": "8c2c596bc6a466572a6a8d3cec3d67ea414f235f",
              "compute_requested": "SERVERLESS_DEFAULT_NOTEBOOK",
              "paid_resources_authorized": False,
              "scope": "one_synthetic_table_one_time_run"}
    client = None
    try:
        client = Client(os.environ.get("DATABRICKS_HOST", ""),
                        os.environ.get("DATABRICKS_TOKEN", ""))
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
    (Path(os.environ.get("RUNNER_TEMP", ".")) / "api04-evidence.json").write_text(
        json.dumps(report, indent=2, sort_keys=True))
    print("DATA_W05_API04=" + json.dumps(report, sort_keys=True))
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())

"""API-06: deploy standalone Serverless migration; validate managed UC inventory."""
from collections import Counter
import datetime as dt
import json
import os
from pathlib import Path
import time

from industrial_lakehouse.platforms.api_provision import Blocked, Client, ROOT, ensure_object
from industrial_lakehouse.platforms.api_smoke import JOBS
from industrial_lakehouse.platforms.api_transfer import MANIFEST_SHA
from industrial_lakehouse.platforms.naming import identifier

SOURCE = Path("notebooks/databricks/02_migrate_release_api06.py")
NOTEBOOK = ROOT + "/notebooks/databricks/02_migrate_release_api06"
TASK = "certified_migration"
TOKEN = "terranova-w05-api06-certified-migration-v1"


def payload():
    return {"run_name": "TerraNova API06 certified snapshot migration",
            "idempotency_token": TOKEN, "timeout_seconds": 1800,
            "tasks": [{"task_key": TASK, "timeout_seconds": 1740, "max_retries": 0,
                       "notebook_task": {"notebook_path": NOTEBOOK, "source": "WORKSPACE"}}]}


def validate(value):
    if (not isinstance(value, dict) or value.get("gate") != "PASS"
            or value.get("scope") != "snapshot_migration_not_native_etl"
            or value.get("manifest_sha256") != MANIFEST_SHA
            or value.get("source_preflight_count") != 47):
        raise Blocked("MIGRATION_EVIDENCE_MISMATCH")
    rows = value.get("tables", [])
    keys = {(r["layer"], r["dataset"]) for r in rows}
    if len(rows) != 47 or len(keys) != 47 or Counter(k[0] for k in keys) != {
            "bronze": 1, "silver": 21, "gold": 25}:
        raise Blocked("MIGRATION_INVENTORY_MISMATCH")
    for row in rows:
        short = identifier("q04_migrated_" + row["layer"] + "_" + row["dataset"])
        if (row.get("table") != "`workspace`.`industrial_dev`.`" + short + "`"
                or row.get("gate") != "PASS" or type(row.get("created")) is not bool
                or any(type(row.get(k)) is not int or row[k] < 0
                       for k in ("count", "version", "source_version"))):
            raise Blocked("TABLE_EVIDENCE_MISMATCH")
    return rows


def execute(client, report, *, sleep=time.sleep, polls=370):
    report["stage"] = "deploy"
    report["notebook"] = ensure_object(client, NOTEBOOK, SOURCE.read_bytes(), True)
    report["stage"] = "submit"
    run_id = client.call("POST", JOBS + "submit", payload=payload()).get("run_id")
    if type(run_id) is not int or run_id <= 0:
        raise Blocked("INVALID_RUN_ID")
    report["databricks_run_id"] = run_id
    print("API06_RUN_ID=" + str(run_id), flush=True)
    report["stage"] = "poll"
    for _ in range(polls):
        run = client.call("GET", JOBS + "get", {"run_id": run_id})
        state = run.get("state", {})
        if state.get("life_cycle_state") in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            matches = [t for t in run.get("tasks", []) if t.get("task_key") == TASK
                       and t.get("state", {}).get("result_state") == "SUCCESS"]
            if state.get("result_state") != "SUCCESS" or len(matches) != 1:
                raise Blocked("DATABRICKS_RUN_NOT_SUCCESS")
            tid = matches[0].get("run_id")
            if type(tid) is not int:
                raise Blocked("INVALID_TASK_ID")
            report["task_run_id"] = tid
            break
        sleep(8)
    else:
        raise Blocked("POLL_LIMIT_RUN_MAY_BE_ACTIVE")
    report["stage"] = "notebook_output"
    out = client.call("GET", JOBS + "get-output", {"run_id": tid})
    value = json.loads(out["notebook_output"]["result"])
    report["notebook_gate"] = value.get("gate")
    report["tables_reported"] = len(value.get("tables", []))
    if value.get("gate") != "PASS":
        for key in ("phase", "current", "exception_class", "error_condition", "sqlstate"):
            if key in value:
                report[key] = value[key]
        raise Blocked("MIGRATION_NOTEBOOK_FAILED")
    rows = validate(value)
    report["stage"] = "verify_uc"
    report["tables_uc_verified"] = 0
    for row in rows:
        short = identifier("q04_migrated_" + row["layer"] + "_" + row["dataset"])
        name = "workspace.industrial_dev." + short
        table = client.call("GET", "/api/2.1/unity-catalog/tables/" + name)
        if (table.get("full_name") != name or table.get("table_type") != "MANAGED"
                or table.get("data_source_format") != "DELTA"):
            raise Blocked("UC_TABLE_MISMATCH")
        report["tables_uc_verified"] += 1
    report.update(status="PASS", stage="complete", tables=47,
                  counts_by_layer={layer: sum(r["count"] for r in rows if r["layer"] == layer)
                                   for layer in ("bronze", "silver", "gold")},
                  created=sum(r["created"] for r in rows),
                  version_map={r["layer"] + "/" + r["dataset"]: r["version"] for r in rows},
                  migration_report="q04_migrated-migration.json",
                  source_preflight_count=47, row_equality="PASS")


def main():
    report = {"status": "BLOCKED", "stage": "configuration", "manifest_sha256": MANIFEST_SHA,
              "scope": "snapshot_migration_not_native_etl", "paid_resources_authorized": False}
    client = None
    try:
        client = Client(os.environ.get("DATABRICKS_HOST", ""), os.environ.get("DATABRICKS_TOKEN", ""))
        execute(client, report)
    except Blocked as exc:
        report["reason"] = str(exc)
    except (ValueError, OSError, TypeError, KeyError):
        report["reason"] = "CONFIG_OR_RESPONSE_ERROR"
    report.update(requests=client.requests if client else 0,
                  post_requests=client.writes if client else 0,
                  commit=os.environ.get("GITHUB_SHA", "local"),
                  run_id=os.environ.get("GITHUB_RUN_ID", "local"),
                  utc=dt.datetime.now(dt.timezone.utc).isoformat())
    (Path(os.environ.get("RUNNER_TEMP", ".")) / "api06-evidence.json").write_text(
        json.dumps(report, indent=2, sort_keys=True))
    print("DATA_W05_API06=" + json.dumps(report, sort_keys=True), flush=True)
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())

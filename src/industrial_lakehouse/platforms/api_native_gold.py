"""API-07: deploy certified standalone Gold bundle and reconcile actual UC tables."""
from collections import Counter
from decimal import Decimal
import datetime as dt
import json
import os
from pathlib import Path
import time

from industrial_lakehouse.platforms.api_gold_bundle import PIN, build_notebook
from industrial_lakehouse.platforms.api_provision import Blocked, Client, ROOT, ensure_object
from industrial_lakehouse.platforms.api_smoke import JOBS
from industrial_lakehouse.platforms.api_transfer import MANIFEST_SHA
from industrial_lakehouse.platforms.naming import identifier

NOTEBOOK = ROOT + "/notebooks/databricks/03_native_gold_api07"
TASK = "native_gold"
MARTS = {"mart_executive_operations", "mart_production_performance",
         "mart_equipment_reliability", "mart_maintenance_backlog",
         "mart_operating_costs", "mart_pipeline_health"}


def payload():
    return {"run_name": "TerraNova API07 certified native Gold",
            "idempotency_token": "terranova-w05-api07-native-gold-v1",
            "timeout_seconds": 2400,
            "tasks": [{"task_key": TASK, "timeout_seconds": 2340, "max_retries": 0,
                       "notebook_task": {"notebook_path": NOTEBOOK, "source": "WORKSPACE"}}]}


def validate(value, digest):
    if (not isinstance(value, dict) or value.get("gate") != "PASS"
            or value.get("scope") != "native_gold_from_migrated_silver"
            or value.get("manifest_sha256") != MANIFEST_SHA
            or value.get("source_commit") != PIN or value.get("bundle_sha256") != digest
            or value.get("mart_rows") != 925 or set(value.get("oracle_marts", [])) != MARTS):
        raise Blocked("NATIVE_GOLD_EVIDENCE_MISMATCH")
    rows = value["tables"]
    if (len(rows) != 25 or Counter(k.split("_", 1)[0] for k in rows)
            != {"dim": 10, "fact": 9, "mart": 6} or not MARTS <= rows.keys()):
        raise Blocked("NATIVE_GOLD_INVENTORY_MISMATCH")
    for name, row in rows.items():
        short = identifier("q05_native_gold_" + name)
        if (row.get("table") != "`workspace`.`industrial_dev`.`" + short + "`"
                or row.get("gate") != "PASS" or row.get("parity") != "PASS"
                or any(type(row.get(k)) is not int or row[k] < 0
                       for k in ("count", "version", "reference_version"))):
            raise Blocked("NATIVE_GOLD_TABLE_MISMATCH")
    metrics = value["business_metrics"]
    if ({k: Decimal(v) for k, v in metrics["production_by_process"].items()}
            != {"EXTRACTION": Decimal(103478), "CRUSHING": Decimal(72027)}
            or any(Decimal(metrics[key]) != expected for key, expected in
                   {"actual_cost": 36000, "budget_cost": 35000, "budget_variance": 1000}.items())
            or metrics["incomplete_equipment_days"] != 5 or metrics["missing_shifts"] != 15):
        raise Blocked("BUSINESS_METRICS_MISMATCH")
    return rows


def execute(client, report, *, sleep=time.sleep, polls=320):
    report["stage"] = "bundle"
    source, digest, metadata = build_notebook()
    report.update(bundle_sha256=digest, bundled_modules=len(metadata), source_commit=PIN)
    report["stage"] = "deploy"
    report["notebook"] = ensure_object(client, NOTEBOOK, source, True)
    report["stage"] = "submit"
    run_id = client.call("POST", JOBS + "submit", payload=payload()).get("run_id")
    if type(run_id) is not int or run_id <= 0:
        raise Blocked("INVALID_RUN_ID")
    report["databricks_run_id"] = run_id
    print("API07_RUN_ID=" + str(run_id), flush=True)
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
    if value.get("gate") != "PASS":
        for key in ("phase", "current", "exception_class", "error_condition", "sqlstate"):
            if key in value:
                report[key] = value[key]
        raise Blocked("NATIVE_GOLD_NOTEBOOK_FAILED")
    rows = validate(value, digest)
    report["stage"] = "verify_uc"
    report["tables_uc_verified"] = 0
    for name in rows:
        target = "workspace.industrial_dev." + identifier("q05_native_gold_" + name)
        item = client.call("GET", "/api/2.1/unity-catalog/tables/" + target)
        if (item.get("full_name") != target or item.get("table_type") != "MANAGED"
                or item.get("data_source_format") != "DELTA"):
            raise Blocked("UC_NATIVE_TABLE_MISMATCH")
        report["tables_uc_verified"] += 1
    report.update(status="PASS", stage="complete", tables=25, mart_rows=925,
                  oracle_marts=value["oracle_marts"], business_metrics=value["business_metrics"],
                  native_version_map={name: row["version"] for name, row in rows.items()},
                  parity="PASS", scope="native_gold_from_migrated_silver",
                  native_bronze_silver_certified=False)


def main():
    report = {"status": "BLOCKED", "stage": "configuration", "manifest_sha256": MANIFEST_SHA,
              "paid_resources_authorized": False}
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
    (Path(os.environ.get("RUNNER_TEMP", ".")) / "api07-evidence.json").write_text(
        json.dumps(report, indent=2, sort_keys=True))
    print("DATA_W05_API07=" + json.dumps(report, sort_keys=True), flush=True)
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())

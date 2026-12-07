"""W05B3: real replay, without deploy, transfer, or permitted table creation."""
import base64
import hashlib
import json
import os
from pathlib import Path
import time
import urllib.parse
import urllib.request

from industrial_lakehouse.platforms import api_migration as migration, api_native_gold as gold
from industrial_lakehouse.platforms.api_provision import Blocked, Client
from industrial_lakehouse.platforms.api_smoke import JOBS

BASE = "/Volumes/workspace/industrial_dev/w05_transfer/"
REPORTS = ("q04_migrated-migration.json", "q05_native-gold.json")
BUNDLE = "6009852b9eb4502f7e0165dd053119dade830a562518a78b71c811ecf74f44eb"
ORIGINAL = {"migration": (907930146478218, 792522582231818),
            "gold": (407934944661238, 574354017364285)}


def normalized(value, stage):
    copy = json.loads(json.dumps(value))
    rows = copy["tables"] if stage == "migration" else copy["tables"].values()
    for row in rows:
        row.pop("created", None)
    return copy


def rows_of(value, stage):
    return value["tables"] if stage == "migration" else list(value["tables"].values())


def verify_replay(before, after, stage):
    if stage == "migration":
        migration.validate(after)
    else:
        gold.validate(after, BUNDLE)
    rows = rows_of(after, stage)
    if any(r.get("created") is not False or r.get("version") != 0 for r in rows):
        raise Blocked("REPLAY_CREATED_OR_CHANGED_TABLE")
    if normalized(before, stage) != normalized(after, stage):
        raise Blocked("REPLAY_EVIDENCE_CHANGED")
    return len(rows)


def read_reports(client):
    output = {}
    for name in REPORTS:
        url = client.origin + "/api/2.0/fs/files" + urllib.parse.quote(BASE + name, safe="/")
        request = urllib.request.Request(url, headers={"Authorization": "Bearer " + client.token})
        client.requests += 1
        with client.opener.open(request, timeout=20) as response:
            raw = response.read(1024 * 1024 + 1)
        if not raw or len(raw) > 1024 * 1024:
            raise Blocked("REPORT_SIZE_INVALID")
        output[name] = (hashlib.sha256(raw).hexdigest(), json.loads(raw))
    return output


def inventory(client, rows):
    result = {}
    for row in rows:
        name = row["table"].replace("`", "")
        if not name.startswith("workspace.industrial_dev."):
            raise Blocked("UNEXPECTED_TARGET")
        item = client.call("GET", "/api/2.1/unity-catalog/tables/" + name)
        table_id = item.get("table_id")
        if (item.get("full_name") != name or item.get("table_type") != "MANAGED"
                or item.get("data_source_format") != "DELTA"
                or not isinstance(table_id, str) or not table_id):
            raise Blocked("UC_IDENTITY_MISMATCH")
        result[name] = table_id
    return result


def read_output(client, tid):
    out = client.call("GET", JOBS + "get-output", {"run_id": tid})
    return json.loads(out["notebook_output"]["result"])


def run_replay(client, stage, report, *, sleep=time.sleep):
    original_run, original_task = ORIGINAL[stage]
    before = read_output(client, original_task)
    if stage == "migration":
        migration.validate(before)
        source, notebook, job = migration.SOURCE.read_bytes(), migration.NOTEBOOK, migration.payload()
        report_name = REPORTS[0]
    else:
        gold.validate(before, BUNDLE)
        source, digest, _ = gold.build_notebook()
        if digest != BUNDLE:
            raise Blocked("BUNDLE_CHANGED")
        notebook, job = gold.NOTEBOOK, gold.payload()
        report_name = REPORTS[1]
    # Read and compare existing notebook; unlike deployment, never create an absent object.
    report["stage"] = "preflight"
    exported = client.call("GET", "/api/2.0/workspace/export", {"path": notebook, "format": "SOURCE"})
    actual = base64.b64decode(exported["content"], validate=True)
    if actual.replace(b"\r\n", b"\n").rstrip(b"\n") != source.replace(b"\r\n", b"\n").rstrip(b"\n"):
        raise Blocked("NOTEBOOK_CHANGED")
    rows = rows_of(before, stage)
    if any(r["version"] != 0 for r in rows):
        raise Blocked("BASELINE_VERSION_MISMATCH")
    reports_before = read_reports(client)
    if reports_before[report_name][1] != before:
        raise Blocked("ORIGINAL_REPORT_MISMATCH")
    ids = inventory(client, rows)
    report["stage"] = "submit_replay"
    job["idempotency_token"] = "terranova-w05b3-replay-" + stage + "-v1"
    job["run_name"] = "TerraNova W05B3 verified replay " + stage
    run_id = client.call("POST", JOBS + "submit", payload=job).get("run_id")
    if type(run_id) is not int or run_id <= 0 or run_id == original_run:
        raise Blocked("REPLAY_RUN_NOT_DISTINCT")
    report["databricks_run_id"] = run_id
    print("W05B3_REPLAY_RUN_ID=" + str(run_id), flush=True)
    report["stage"] = "poll"
    for _ in range(170):
        run = client.call("GET", JOBS + "get", {"run_id": run_id})
        state = run.get("state", {})
        if state.get("life_cycle_state") in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            matches = [t for t in run.get("tasks", []) if t.get("task_key") == job["tasks"][0]["task_key"]
                       and t.get("state", {}).get("result_state") == "SUCCESS"]
            if state.get("result_state") != "SUCCESS" or len(matches) != 1:
                raise Blocked("REPLAY_JOB_FAILED")
            tid = matches[0].get("run_id")
            if type(tid) is not int or tid == original_task:
                raise Blocked("REPLAY_TASK_NOT_DISTINCT")
            report["task_run_id"] = tid
            break
        sleep(15)
    else:
        raise Blocked("POLL_LIMIT_RUN_MAY_BE_ACTIVE")
    report["stage"] = "reconcile"
    after = read_output(client, tid)
    report["notebook_gate"] = after.get("gate")
    if after.get("gate") != "PASS":
        for key in ("phase", "current", "exception_class", "error_condition", "sqlstate"):
            if key in after:
                report[key] = after[key]
        raise Blocked("REPLAY_NOTEBOOK_FAILED")
    count = verify_replay(before, after, stage)
    if inventory(client, rows_of(after, stage)) != ids:
        raise Blocked("TABLE_IDENTITY_CHANGED")
    reports_after = read_reports(client)
    if {k: v[0] for k, v in reports_before.items()} != {k: v[0] for k, v in reports_after.items()}:
        raise Blocked("PUBLISHED_REPORT_BYTES_CHANGED")
    report.update(status="PASS", stage="complete", tables_verified=count,
                  tables_created=0, table_versions_unchanged=True, table_ids_unchanged=True,
                  exact_output_parity=True, report_bytes_unchanged=True,
                  report_sha256={k: v[0] for k, v in reports_after.items()},
                  original_run_id=original_run, original_task_id=original_task,
                  source_transfer_repeated=False)


def main():
    stage = os.environ.get("REPLAY_STAGE", "")
    report = {"status": "BLOCKED", "stage": "configuration", "replay": stage,
              "paid_resources_authorized": False}
    client = None
    try:
        if stage not in ORIGINAL:
            raise Blocked("INVALID_REPLAY_STAGE")
        client = Client(os.environ.get("DATABRICKS_HOST", ""), os.environ.get("DATABRICKS_TOKEN", ""))
        run_replay(client, stage, report)
    except Blocked as exc:
        report["reason"] = str(exc)
    except (ValueError, OSError, TypeError, KeyError):
        report["reason"] = "CONFIG_OR_RESPONSE_ERROR"
    report.update(requests=client.requests if client else 0,
                  post_requests=client.writes if client else 0,
                  commit=os.environ.get("GITHUB_SHA", "local"),
                  github_run_id=os.environ.get("GITHUB_RUN_ID", "local"))
    (Path(os.environ.get("RUNNER_TEMP", ".")) / ("w05b3-" + stage + ".json")).write_text(
        json.dumps(report, sort_keys=True, indent=2))
    print("DATA_W05B3_REPLAY=" + json.dumps(report, sort_keys=True), flush=True)
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())

"""Read-only diagnosis of the existing API-04 run; no retry or new compute."""
import json
import os
import re
from pathlib import Path

from industrial_lakehouse.platforms.api_provision import Client, Blocked
from industrial_lakehouse.platforms.api_smoke import JOBS, TABLE

RUN = 630764475265041
PATTERNS = {
    "serverless": r"serverless",
    "environment": r"environment",
    "environment_key": r"environment.key",
    "environment_version": r"environment.version|client.version",
    "quota": r"quota|resource.limit|capacity.limit",
    "compute": r"compute|cluster",
    "permission": r"permission|unauthoriz|forbidden|access.denied",
    "notebook": r"notebook",
    "path": r"path|not.found|does.not.exist",
    "python_import": r"modulenotfound|importerror|no.module.named",
    "workspace_file": r"workspace.file|workspace.local|file.system",
    "spark_connect": r"spark.connect|jvm|not.supported",
    "delta": r"delta",
    "widget": r"widget",
    "timeout": r"timeout|timed.out",
    "internal": r"internal.error",
    "free_edition": r"free.edition",
    "run_as": r"run.as",
    "missing_compute": r"no.compute|compute.*required|cluster.*required|cluster.*specified",
    "invalid_parameter": r"invalid.parameter|invalid.argument|invalid.request",
    "unsupported": r"unsupported|not.supported",
    "disabled": r"disabled|not.enabled",
    "unavailable": r"unavailable|not.available",
    "startup": r"start.up|launch|provision|initializ",
    "code_execution": r"traceback|pythonexception|execution.error",
    "repo_root": r"absolute git folder path required",
    "execute_widget": r"set execute=yes",
    "snapshot_mismatch": r"managed snapshot readback mismatch",
}


def safe_code(value):
    if isinstance(value, str) and re.fullmatch(r"[A-Z][A-Z0-9_]{0,79}", value):
        return value
    return None


def summarize(obj):
    state = obj.get("state", {})
    status = obj.get("status", {})
    term = status.get("termination_details", {}) or {}
    fields = [state.get("state_message"), term.get("message"), obj.get("error"),
              obj.get("error_trace"), obj.get("error_code")]
    message = "\n".join(v for v in fields if isinstance(v, str))
    return {
        "lifecycle": safe_code(state.get("life_cycle_state")),
        "result": safe_code(state.get("result_state")),
        "status": safe_code(status.get("state")),
        "termination_code": safe_code(term.get("code")),
        "termination_type": safe_code(term.get("type")),
        "error_code": safe_code(obj.get("error_code")),
        "message_present": bool(message),
        "message_length": len(message),
        "diagnostic_tags": sorted(k for k, p in PATTERNS.items()
                                  if re.search(p, message, re.I)),
    }


def main():
    report = {"status": "BLOCKED", "databricks_run_id": RUN, "remote_writes": 0}
    client = None
    try:
        client = Client(os.environ.get("DATABRICKS_HOST", ""),
                        os.environ.get("DATABRICKS_TOKEN", ""))
        run = client.call("GET", JOBS + "get", {"run_id": RUN})
        report["run"] = summarize(run)
        tasks = run.get("tasks", [])
        report["task_count"] = len(tasks)
        report["tasks"] = []
        for task in tasks[:2]:
            item = summarize(task)
            task_id = task.get("run_id")
            if type(task_id) is int:
                item["task_run_id"] = task_id
                try:
                    output = client.call("GET", JOBS + "get-output", {"run_id": task_id})
                    item["output"] = summarize(output)
                except Blocked as exc:
                    item["output_status"] = str(exc)
            report["tasks"].append(item)
        if not tasks:
            try:
                report["run_output"] = summarize(
                    client.call("GET", JOBS + "get-output", {"run_id": RUN}))
            except Blocked as exc:
                report["run_output_status"] = str(exc)
        table = client.call("GET", "/api/2.1/unity-catalog/tables/" + TABLE, missing=True)
        report["smoke_table_exists"] = table is not None
        report["status"] = "DIAGNOSED"
    except (Blocked, ValueError, OSError) as exc:
        report["reason"] = str(exc) if isinstance(exc, Blocked) else "CONFIG_OR_RESPONSE_ERROR"
    report["requests"] = client.requests if client else 0
    (Path(os.environ.get("RUNNER_TEMP", ".")) / "api04-diagnostic.json").write_text(
        json.dumps(report, indent=2, sort_keys=True))
    print("DATA_W05_API04_DIAG=" + json.dumps(report, sort_keys=True))
    return 0 if report["status"] == "DIAGNOSED" else 1


if __name__ == "__main__":
    raise SystemExit(main())

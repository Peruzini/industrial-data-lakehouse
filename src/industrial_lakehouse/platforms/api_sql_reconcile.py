"""Read-only reconciliation of existing isolated SQL run and UC metadata."""
import json
import os
from pathlib import Path
import re

from industrial_lakehouse.platforms.api_isolated_sql import COLUMNS, TASK, validate_output
from industrial_lakehouse.platforms.api_provision import Blocked, Client
from industrial_lakehouse.platforms.api_smoke import JOBS, TABLE

RUN = 382195181751340
TASK_RUN = 484421368938910


def decimal_pair(text):
    if not isinstance(text, str):
        return None
    match = re.fullmatch(r"decimal\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)", text.strip(), re.I)
    return [int(x) for x in match.groups()] if match else None


def reconcile_decimal(column):
    text_pair = decimal_pair(column.get("type_text"))
    try:
        raw = json.loads(column.get("type_json", "null"))
    except (TypeError, ValueError):
        raw = None
    json_pair = decimal_pair(raw.get("type") if isinstance(raw, dict) else raw)
    auxiliary = [column.get("type_precision"), column.get("type_scale")]
    auxiliary = [x if type(x) is int and 0 <= x <= 38 else None for x in auxiliary]
    result = {"type_text_decimal": text_pair, "type_json_decimal": json_pair,
              "auxiliary_precision_scale": auxiliary,
              "auxiliary_matches": auxiliary == [12, 2],
              "type_json_present": column.get("type_json") is not None}
    # type_text is the documented full SQL type. If another full representation
    # is supplied, it must agree; never accept an incorrect decimal type.
    if text_pair != [12, 2]:
        return result, False
    if result["type_json_present"] and json_pair != [12, 2]:
        return result, False
    if auxiliary == [0, 0] and json_pair == text_pair == [12, 2]:
        # Observed UC placeholder: zero precision cannot be a valid DECIMAL.
        # Require both complete representations AND independently typed notebook readback.
        result["auxiliary_zero_placeholder"] = True
    elif any(x is not None and x != y for x, y in zip(auxiliary, [12, 2])):
        return result, False
    return result, True


def verify(client, report):
    run = client.call("GET", JOBS + "get", {"run_id": RUN})
    matches = [t for t in run.get("tasks", []) if t.get("task_key") == TASK
               and t.get("run_id") == TASK_RUN and t.get("state", {}).get("result_state") == "SUCCESS"]
    if run.get("state", {}).get("result_state") != "SUCCESS" or len(matches) != 1:
        raise Blocked("RUN_EVIDENCE_MISMATCH")
    value = validate_output(client.call("GET", JOBS + "get-output", {"run_id": TASK_RUN}))
    if (value.get("gate") != "PASS" or value.get("scope") != "synthetic_noncommercial"
            or value.get("module_dependencies") != 0 or value.get("select_verified") is not True
            or value.get("typed_readback") is not True or value.get("count") != 1
            or value.get("columns") != COLUMNS or type(value.get("version")) is not int
            or value["version"] < 0 or type(value.get("created")) is not bool
            or value.get("table") != "`workspace`.`industrial_dev`.`w05_smoke_bronze_platform_smoke`"):
        raise Blocked("NOTEBOOK_EVIDENCE_MISMATCH")
    report.update(notebook_gate="PASS", count=1, version=value["version"],
                  created=value["created"], typed_readback=True, module_dependencies=0)
    table = client.call("GET", "/api/2.1/unity-catalog/tables/" + TABLE)
    if (table.get("full_name") != TABLE or table.get("table_type") != "MANAGED"
            or table.get("data_source_format") != "DELTA"):
        raise Blocked("DELTA_METADATA_MISMATCH")
    columns = table.get("columns", [])
    actual = [(c.get("name"), c.get("type_name")) for c in columns]
    if actual != [("id", "INT"), ("amount", "DECIMAL"), ("operational_date", "DATE"),
                  ("note", "STRING")]:
        raise Blocked("COLUMN_METADATA_MISMATCH")
    report.update(table=TABLE, table_type="MANAGED", format="DELTA", columns=actual)
    evidence, passed = reconcile_decimal(columns[1])
    report["decimal_metadata"] = evidence
    if not passed:
        raise Blocked("DECIMAL_METADATA_CONFLICT")
    report.update(status="PASS", architecture="ISOLATED_SQL_CTAS",
                  generic_adapter_certified=False)


def main():
    report = {"status": "BLOCKED", "databricks_run_id": RUN, "task_run_id": TASK_RUN,
              "remote_writes": 0, "new_compute_runs": 0, "package_transferred": False}
    client = None
    try:
        client = Client(os.environ.get("DATABRICKS_HOST", ""), os.environ.get("DATABRICKS_TOKEN", ""))
        verify(client, report)
    except Blocked as exc:
        report["reason"] = str(exc)
    except (ValueError, OSError, TypeError, KeyError):
        report["reason"] = "CONFIG_OR_RESPONSE_ERROR"
    report["requests"] = client.requests if client else 0
    (Path(os.environ.get("RUNNER_TEMP", ".")) / "api04d3a-evidence.json").write_text(
        json.dumps(report, indent=2, sort_keys=True))
    print("DATA_W05_API04D3A=" + json.dumps(report, sort_keys=True), flush=True)
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())

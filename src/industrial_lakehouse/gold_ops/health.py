"""Independent stage/attempt grain; no cross-stage record totals."""
from datetime import datetime


def bronze_health(receipts):
    seen = set()
    rows = []
    for receipt in receipts:
        run = receipt["run_id"]
        if run in seen:
            raise ValueError("duplicate receipt attempt")
        seen.add(run)
        terminal = sum(receipt[key] for key in (
            "inserted_count", "replay_count", "rejected_count", "conflict_count"))
        if receipt["status"] == "SUCCESS" and terminal != receipt["input_count"]:
            raise ValueError("unreconciled successful attempt")
        elapsed = (datetime.fromisoformat(receipt["finished_at"]) -
                   datetime.fromisoformat(receipt["started_at"])).total_seconds()
        if elapsed < 0:
            raise ValueError("negative duration")
        rows.append(dict(stage="bronze", run_id=run, status=receipt["status"],
                         input_count=receipt["input_count"],
                         accepted_count=receipt["inserted_count"],
                         replay_count=receipt["replay_count"],
                         rejected_count=receipt["rejected_count"],
                         conflict_count=receipt["conflict_count"], duration_seconds=elapsed,
                         output_version=receipt["output_version"]))
    return rows


def silver_health(manifest):
    return dict(stage="silver", run_id=manifest["run_id"], status=manifest["gate"],
                input_count=manifest["snapshot_input"],
                accepted_count=sum(manifest["accepted_counts"].values()),
                replay_count=None, rejected_count=manifest["rejected_events"],
                conflict_count=None, duration_seconds=None, output_version=None,
                input_bronze_version=manifest["input_bronze_version"])

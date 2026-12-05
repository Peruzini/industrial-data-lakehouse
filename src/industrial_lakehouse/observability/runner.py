"""Single-writer execution adapter for durable Bronze outcomes."""
from datetime import datetime, timezone
import logging
from pathlib import Path

from industrial_lakehouse.operations.state import advance_cursor, write_receipt

LOGGER = logging.getLogger(__name__)


def timestamp():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def execute_attempt(*, run_id, manifest, ingest, receipts_dir: Path, state_path: Path,
                    logical_path):
    """Ingest callback returns a verified C3 receipt; exceptions fail closed.

    A successful callback is trusted only by the integration adapter; generic
    exception receipts do not assert that no physical write took place.
    """
    allowed = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
    if not run_id or any(c not in allowed for c in run_id):
        raise ValueError("unsafe run id")
    started = timestamp()
    receipt_path = receipts_dir / f"{run_id}.json"
    if receipt_path.exists():
        raise ValueError("attempt already recorded; use a new run id")
    try:
        result = ingest()
        if any(result.get(k) != v for k, v in {
            "run_id": run_id, "batch_id": manifest["batch_id"],
            "cursor_before": manifest["cursor_before"], "cursor_after": manifest["cursor_after"],
        }.items()):
            raise ValueError("receipt identity mismatch")
    except Exception:
        # Do not log potentially sensitive exception text or infer committed counts.
        result = {
            "run_id": run_id, "batch_id": manifest["batch_id"], "stage": "bronze",
            "status": "FAILED", "started_at": started, "finished_at": timestamp(),
            "input_count": manifest["record_count"], "inserted_count": 0, "replay_count": 0,
            "rejected_count": 0, "conflict_count": 0, "error_code": "INGEST_UNCERTAIN",
            "table_path": logical_path, "output_version": None,
            "cursor_before": manifest["cursor_before"], "cursor_after": manifest["cursor_after"],
            "contract_version": "0.2.0",
        }
    write_receipt(receipt_path, result)
    if result["status"] == "SUCCESS":
        advance_cursor(state_path, receipt_path, durable_verified=True)
    LOGGER.info("bronze_attempt status=%s input=%d inserted=%d replay=%d",
                result["status"], result["input_count"], result["inserted_count"],
                result["replay_count"])
    return result

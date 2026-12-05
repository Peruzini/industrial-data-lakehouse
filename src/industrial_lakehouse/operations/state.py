"""Atomic local run receipts and guarded cursor advancement."""
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import tempfile


class StateError(ValueError):
    """Invalid result or stale operational state."""


COUNTS = ("input_count", "inserted_count", "replay_count", "rejected_count", "conflict_count")


def atomic_json(path: Path, value: dict) -> None:
    """Atomic replacement on same filesystem; no multi-writer or power-loss guarantee."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as stream:
            temporary = Path(stream.name)
            json.dump(value, stream, sort_keys=True, ensure_ascii=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def read_state(path: Path) -> dict:
    if not path.exists():
        return {"cursor": None, "last_run_id": None}
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict) or not {"cursor", "last_run_id"} <= value.keys():
        raise StateError("invalid stored state")
    return value


def validate_result(result: dict) -> None:
    for name in ("run_id", "batch_id", "stage", "started_at", "finished_at", "contract_version"):
        if not isinstance(result.get(name), str) or not result[name].strip():
            raise StateError(f"missing {name}")
    if result["contract_version"] != "0.2.0":
        raise StateError("unsupported contract version")
    if result.get("status") not in {"SUCCESS", "FAILED"}:
        raise StateError("invalid status")
    if not {"cursor_before", "cursor_after", "error_code", "output_version", "table_path"} <= result.keys():
        raise StateError("missing result metadata")
    try:
        times = [datetime.fromisoformat(result[key].replace("Z", "+00:00"))
                 for key in ("started_at", "finished_at")]
        if any(stamp.utcoffset() != timedelta(0) for stamp in times) or times[0] > times[1]:
            raise ValueError
    except ValueError as exc:
        raise StateError("invalid UTC run interval") from exc
    for key in COUNTS:
        if type(result.get(key)) is not int or result[key] < 0:
            raise StateError(f"invalid {key}")
    total = sum(result[key] for key in COUNTS[1:])
    if total > result["input_count"]:
        raise StateError("classification exceeds input count")
    if result["status"] == "SUCCESS":
        if total != result["input_count"] or result["error_code"] is not None:
            raise StateError("incomplete or erroneous success")
        if type(result["output_version"]) is not int or result["output_version"] < 0:
            raise StateError("missing verified output version")


def write_receipt(path: Path, result: dict) -> None:
    validate_result(result)
    if path.exists():
        existing = json.loads(path.read_text(encoding="utf-8"))
        if existing != result:
            raise StateError("attempt receipt is immutable")
        return
    atomic_json(path, result)


def advance_cursor(path: Path, receipt_path: Path, *, durable_verified: bool) -> bool:
    """Commit cursor only from a persisted successful receipt and external readback proof."""
    result = json.loads(receipt_path.read_text(encoding="utf-8"))
    validate_result(result)
    if (
        not durable_verified or result["status"] != "SUCCESS"
        or result["conflict_count"] or result["rejected_count"]
    ):
        raise StateError("cursor advance blocked")
    current = read_state(path)
    if current["last_run_id"] == result["run_id"]:
        if current["cursor"] != result["cursor_after"]:
            raise StateError("inconsistent replay state")
        return False
    if (
        current.get("last_batch_id") == result["batch_id"]
        and current["cursor"] == result["cursor_after"]
        and result["inserted_count"] == 0
    ):
        return False
    if current["cursor"] != result["cursor_before"]:
        raise StateError("stale cursor")
    atomic_json(path, {"cursor": result["cursor_after"], "last_run_id": result["run_id"],
                       "last_batch_id": result["batch_id"]})
    return True

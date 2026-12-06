"""Read-only stage handoff verification for the first W04 increment."""
from datetime import datetime, timedelta
import hashlib
import json
import re

STAGES = ("sources", "bronze", "silver", "gold", "governance", "lineage", "observe")


def receipt_hash(receipt):
    return hashlib.sha256(json.dumps(receipt, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def utc(value):
    instant = datetime.fromisoformat(value)
    if instant.utcoffset() != timedelta(0):
        raise ValueError("UTC required")
    return instant


def verify_receipt(root, run_id, stage, previous_hash=None):
    """Validate one immutable receipt and return its digest; never execute a stage."""
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}", run_id):
        raise ValueError("invalid run identity")
    if stage not in STAGES:
        raise ValueError("unknown stage")
    if stage == "sources":
        if previous_hash is not None:
            raise ValueError("sources cannot have predecessor")
    elif not isinstance(previous_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", previous_hash):
        raise ValueError("missing predecessor digest")
    path = root / run_id / (stage + ".json")
    receipt = json.loads(path.read_text(encoding="utf-8"))
    if (receipt.get("schema_version") != 1 or receipt.get("run_id") != run_id
            or receipt.get("stage") != stage or receipt.get("status") != "PASS"):
        raise ValueError("stage not certified")
    if receipt.get("input_receipt_hash") != previous_hash:
        raise ValueError("stage predecessor mismatch")
    if utc(receipt["finished_at"]) < utc(receipt["started_at"]):
        raise ValueError("negative stage duration")
    if not isinstance(receipt.get("output"), dict) or not receipt["output"]:
        raise ValueError("missing stage output")
    return receipt_hash(receipt)

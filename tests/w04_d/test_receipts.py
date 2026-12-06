import json

import pytest

from industrial_lakehouse.orchestration.receipts import STAGES, verify_receipt


def write(root, run, stage, predecessor, **changes):
    path = root / run / (stage + ".json")
    path.parent.mkdir(parents=True, exist_ok=True)
    receipt = dict(schema_version=1, run_id=run, stage=stage, status="PASS",
                   input_receipt_hash=predecessor, started_at="2025-02-01T00:00:00Z",
                   finished_at="2025-02-01T00:00:01Z", output={"version": 0})
    path.write_text(json.dumps(dict(receipt, **changes)))
    return path


def test_complete_chain_and_tampering(tmp_path):
    predecessor = None
    for stage in STAGES:
        write(tmp_path, "run-1", stage, predecessor)
        predecessor = verify_receipt(tmp_path, "run-1", stage, predecessor)
    assert len(predecessor) == 64
    first = verify_receipt(tmp_path, "run-1", "sources")
    write(tmp_path, "run-1", "bronze", "0" * 64)
    with pytest.raises(ValueError, match="predecessor"):
        verify_receipt(tmp_path, "run-1", "bronze", first)


def test_failure_and_unsafe_path(tmp_path):
    write(tmp_path, "run-1", "sources", None, status="FAIL")
    with pytest.raises(ValueError, match="certified"):
        verify_receipt(tmp_path, "run-1", "sources")
    with pytest.raises(ValueError, match="identity"):
        verify_receipt(tmp_path, "../escape", "sources")

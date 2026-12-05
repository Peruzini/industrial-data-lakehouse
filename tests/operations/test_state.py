import pytest

from industrial_lakehouse.observability.retry import retry_delay
from industrial_lakehouse.operations.state import StateError, advance_cursor, read_state, write_receipt

STAMP = "2025-01-01T03:00:00Z"


def result(**overrides):
    value = {
        "run_id": "R1", "batch_id": "B1", "stage": "bronze", "status": "SUCCESS",
        "started_at": STAMP, "finished_at": STAMP, "input_count": 2,
        "inserted_count": 1, "replay_count": 1, "rejected_count": 0, "conflict_count": 0,
        "error_code": None, "table_path": "bronze/telemetry", "output_version": 1,
        "cursor_before": None, "cursor_after": "C1", "contract_version": "0.2.0",
    }
    value.update(overrides)
    return value


def test_receipt_commit_and_replay(tmp_path):
    receipt, state = tmp_path / "receipt.json", tmp_path / "state.json"
    write_receipt(receipt, result())
    assert advance_cursor(state, receipt, durable_verified=True)
    assert read_state(state)["cursor"] == "C1"
    assert not advance_cursor(state, receipt, durable_verified=True)
    with pytest.raises(StateError, match="immutable"):
        write_receipt(receipt, result(cursor_after="different"))


@pytest.mark.parametrize("overrides", [
    {"status": "FAILED", "error_code": "TIMEOUT", "output_version": None},
    {"conflict_count": 1, "replay_count": 0},
    {"rejected_count": 1, "replay_count": 0},
])
def test_failure_does_not_advance(tmp_path, overrides):
    receipt, state = tmp_path / "receipt.json", tmp_path / "state.json"
    write_receipt(receipt, result(**overrides))
    with pytest.raises(StateError):
        advance_cursor(state, receipt, durable_verified=True)
    assert not state.exists()


def test_stale_and_unverified(tmp_path):
    receipt, state = tmp_path / "receipt.json", tmp_path / "state.json"
    write_receipt(receipt, result(cursor_before="unexpected"))
    with pytest.raises(StateError, match="blocked"):
        advance_cursor(state, receipt, durable_verified=False)
    with pytest.raises(StateError, match="stale"):
        advance_cursor(state, receipt, durable_verified=True)
    assert not state.exists()


def test_retry_boundaries():
    assert retry_delay("HTTP_503", 1) == 1
    assert retry_delay("HTTP_503", 2) == 2
    assert retry_delay("HTTP_503", 3) is None
    assert retry_delay("INVALID_SCHEMA", 1) is None

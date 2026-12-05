import pytest

from industrial_lakehouse.observability.runner import execute_attempt
from industrial_lakehouse.operations.state import StateError, read_state
from test_state import result


def manifest():
    return {"batch_id": "B1", "cursor_before": None, "cursor_after": "C1", "record_count": 2}


def run(tmp_path, callback, run_id="R1"):
    return execute_attempt(
        run_id=run_id, manifest=manifest(), ingest=callback,
        receipts_dir=tmp_path / "receipts", state_path=tmp_path / "state.json",
        logical_path="bronze/telemetry",
    )


def test_success_and_immutable_attempt(tmp_path):
    assert run(tmp_path, result)["status"] == "SUCCESS"
    assert read_state(tmp_path / "state.json")["cursor"] == "C1"
    with pytest.raises(ValueError, match="already recorded"):
        run(tmp_path, result)


def test_uncertain_write_keeps_cursor(tmp_path):
    def fail():
        raise OSError("simulated interruption")
    failed = run(tmp_path, fail)
    assert failed["error_code"] == "INGEST_UNCERTAIN"
    assert not (tmp_path / "state.json").exists()
    assert (tmp_path / "receipts/R1.json").exists()
    assert run(tmp_path, lambda: result(run_id="R2"), "R2")["status"] == "SUCCESS"


def test_conflict_keeps_cursor(tmp_path):
    failed = run(tmp_path, lambda: result(
        status="FAILED", conflict_count=1, inserted_count=0, replay_count=0,
        error_code="IDENTITY_CONFLICT", output_version=None,
    ))
    assert failed["status"] == "FAILED"
    assert not (tmp_path / "state.json").exists()


def test_stale_cursor_has_receipt(tmp_path):
    (tmp_path / "state.json").write_text('{"cursor":"OTHER","last_run_id":"old"}')
    with pytest.raises(StateError, match="stale"):
        run(tmp_path, result)
    assert read_state(tmp_path / "state.json")["cursor"] == "OTHER"
    assert (tmp_path / "receipts/R1.json").exists()

import pytest

from industrial_lakehouse.monitoring.metrics import (
    decisions, freshness_metric, quality_metric, stage_metric,
)


def test_q03_counts_and_thresholds():
    quality = quality_metric(dict(snapshot_input=18576, rejected_events=157,
                                  accepted_counts={"all": 18419}))
    assert quality["rejection_fraction"] == pytest.approx(157 / 18576)
    stage = stage_metric(dict(run_id="dev", stage="silver", status="PASS",
                             started_at="2025-02-01T00:00:00Z",
                             finished_at="2025-02-01T00:01:00Z", secret="not emitted"))
    assert stage["duration_seconds"] == 60 and "secret" not in stage
    age = freshness_metric("2025-02-02T03:00:00Z", "2025-02-01T03:00:00Z")
    result = decisions([stage], quality, age, 5)
    assert result == {"gate": "PASS", "alerts": [
        {"code": "INCOMPLETE_EXPOSURE", "severity": "WARNING"}]}


def test_failure_and_invalid_counts():
    quality = quality_metric(dict(snapshot_input=100, rejected_events=3,
                                  accepted_counts={"all": 97}))
    result = decisions([{"stage": "gold", "status": "FAIL"}], quality, 86401, 0)
    assert result["gate"] == "FAIL"
    assert {a["code"] for a in result["alerts"]} == {
        "STAGE_FAILED", "QUALITY_THRESHOLD", "STALE_INPUT"}
    with pytest.raises(ValueError, match="reconciliation"):
        quality_metric(dict(snapshot_input=100, rejected_events=3,
                            accepted_counts={"all": 98}))
    with pytest.raises(ValueError, match="cutoff"):
        freshness_metric("2025-02-01T03:00:00Z", "2025-02-02T03:00:00Z")

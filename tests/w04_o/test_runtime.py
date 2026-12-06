import hashlib
import json

import pytest

from industrial_lakehouse.monitoring.runtime import STAGES, persist_report, report


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))


def test_persistent_report_and_recovered_failure(tmp_path):
    root = tmp_path / "run"
    silver = dict(gate="PASS", input_bronze_version=23, snapshot_input=18576,
                  accepted_counts={"all": 18419}, rejected_events=157)
    save(root / "silver-data/publication.json", silver)
    save(root / "gold-data/publication.json",
         dict(gate="PASS", input_bronze_version=23, cutoff="2025-02-01T03:00:00Z",
              silver_manifest_hash=hashlib.sha256(json.dumps(silver, sort_keys=True).encode()).hexdigest()))
    for stage in STAGES:
        receipt = dict(run_id="run", stage=stage, status="PASS",
                       started_at="2025-02-02T03:00:00Z", finished_at="2025-02-02T03:00:01Z")
        save(root / (stage + ".json"), receipt)
        save(root / "attempts" / (stage + ".json"),
             dict(receipt, attempt_id=stage, error_code=None, secret="do not expose"))
    source = json.loads((root / "sources.json").read_text())
    save(root / "attempts/source-retry.json",
         dict(source, attempt_id="retry", status="FAIL", error_code="TRANSIENT"))
    result = report(root, logical_observed_at="2025-02-02T03:00:00Z",
                    incomplete_days=5, missing_shifts=15)
    assert result["gate"] == "PASS"
    assert result["quality"]["rejection_fraction"] == pytest.approx(157 / 18576)
    assert {a["code"] for a in result["alerts"]} == {
        "INCOMPLETE_EXPOSURE", "RECOVERED_STAGE_FAILURE"}
    assert len(result["attempts"]) == 7 and "secret" not in json.dumps(result)
    first = persist_report(root, result)
    assert first == persist_report(root, result)
    assert len(list((root / "alerts").glob("*.json"))) == 2
    assert first["alerts"] == 2
    with pytest.raises(ValueError, match="immutable"):
        persist_report(root, dict(result, missing_shifts=99))

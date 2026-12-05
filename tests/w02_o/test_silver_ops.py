import json

import pytest

from industrial_lakehouse.silver_ops.publication import publish
from industrial_lakehouse.silver_ops.quarantine import Quarantine


def test_quarantine_replay_and_resolution(tmp_path):
    q = Quarantine(tmp_path)
    record = dict(event_identity="event-1", rule_id="DQ_NULL", rule_version="1",
                  source="S04", entity="telemetry_reading", batch_id="B1",
                  record_hash="hash", bronze_locator="bronze/raw@4:event-1",
                  observed_at="2025-02-01T00:00:00Z")
    key = q.record(**record)
    assert q.record(**record) == key
    assert len(list(tmp_path.glob("*.json"))) == 1
    with pytest.raises(ValueError, match="conflicting"):
        q.record(**dict(record, record_hash="different"))
    resolution = dict(reprocess_run_id="R2", corrected_event_identity="event-2",
                      resolved_at="2025-02-02T00:00:00Z")
    assert q.resolve(key, **resolution)
    assert not q.resolve(key, **resolution)
    assert json.loads((tmp_path / f"{key}.json").read_text())["status"] == "RESOLVED"


def test_publication_fail_closed_and_replay(tmp_path):
    path = tmp_path / "publication.json"
    manifest = dict(run_id="R1", input_bronze_version=4, gate="PASS",
                    tables={"equipment": 0, "quarantine": 1})
    with pytest.raises(ValueError, match="blocked"):
        publish(path, manifest, verified=False)
    assert not path.exists()
    assert publish(path, manifest, verified=True)
    assert not publish(path, manifest, verified=True)
    with pytest.raises(ValueError, match="stale"):
        publish(path, dict(manifest, run_id="R2", input_bronze_version=3), verified=True)
    assert json.loads(path.read_text()) == manifest

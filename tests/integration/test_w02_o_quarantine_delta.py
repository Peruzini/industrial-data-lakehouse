import pytest

from industrial_lakehouse.silver_ops.delta_quarantine import metrics, record, resolve
from industrial_lakehouse.silver_ops.publication import publish
from industrial_lakehouse.spark import create_local_session


@pytest.mark.integration
def test_durable_quarantine_and_publication(tmp_path):
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        path = tmp_path / "quarantine"
        event = dict(event_identity="event-1", rule_id="DQ_NULL", rule_version="1",
                     source="S04", entity="telemetry_reading", batch_id="B1",
                     record_hash="hash", bronze_locator="bronze/raw@4:event-1",
                     observed_at="2025-02-01T00:00:00Z")
        first = record(spark, path, event)
        assert first["inserted"]
        replay = record(spark, path, event)
        assert replay["version"] == first["version"] and not replay["inserted"]
        with pytest.raises(ValueError, match="conflicting"):
            record(spark, path, dict(event, record_hash="different"))
        kwargs = dict(reprocess_run_id="R2", corrected_event_identity="event-2",
                      resolved_at="2025-02-02T00:00:00Z")
        with pytest.raises(ValueError, match="verified"):
            resolve(spark, path, first["id"], verified=False, **kwargs)
        resolution = resolve(spark, path, first["id"], verified=True, **kwargs)
        assert resolution["changed"]
        assert not resolve(spark, path, first["id"], verified=True, **kwargs)["changed"]
        assert metrics(spark, path) == [
            dict(entity="telemetry_reading", rule_id="DQ_NULL", status="RESOLVED", count=1)]
        manifest = dict(run_id="R2", input_bronze_version=4, gate="PASS",
                        tables={"quarantine": resolution["version"]})
        publication = tmp_path / "publication.json"
        with pytest.raises(ValueError, match="blocked"):
            publish(publication, manifest, verified=False)
        assert publish(publication, manifest, verified=True)
        assert not publish(publication, manifest, verified=True)
    finally:
        spark.stop()

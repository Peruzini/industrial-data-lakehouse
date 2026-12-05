import pytest

from industrial_lakehouse.bronze.persistence import ingest
from industrial_lakehouse.spark import create_local_session
from test_envelope import batch, record


@pytest.mark.integration
def test_delta_replay_conflict_and_raw_content(tmp_path):
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        r = record()
        manifest = batch(tmp_path, [r, r])
        path = tmp_path / "delta"
        first = ingest(spark, manifest, path, "R1", "bronze/telemetry")
        assert first["status"] == "SUCCESS"
        assert (first["inserted_count"], first["replay_count"]) == (1, 1)
        replay = ingest(spark, manifest, path, "R2", "bronze/telemetry")
        assert replay["output_version"] == first["output_version"]
        assert (replay["inserted_count"], replay["replay_count"]) == (0, 2)
        failed = ingest(spark, batch(tmp_path, [record("changed")]), path, "R3", "bronze/telemetry")
        assert failed["status"] == "FAILED" and failed["conflict_count"] == 1
        rows = spark.read.format("delta").load(str(path)).collect()
        assert len(rows) == 1 and rows[0].raw_text == r["raw_text"]
        assert rows[0]._pipeline_run_id == "R1"
    finally:
        spark.stop()

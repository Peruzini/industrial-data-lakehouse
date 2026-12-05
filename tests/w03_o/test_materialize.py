import json

import pytest

from industrial_lakehouse.gold_ops.materialize import GRAINS, materialize_gold, pipeline_health
from industrial_lakehouse.spark import create_local_session


def test_real_gold_publication_and_replay(tmp_path):
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        silver = dict(run_id="S1", gate="PASS", input_bronze_version=23,
                      snapshot_input=18576, accepted_counts={"test": 18419}, rejected_events=157)
        receipt = dict(run_id="B1", status="SUCCESS", input_count=3, inserted_count=2,
                       replay_count=1, rejected_count=0, conflict_count=0, output_version=2,
                       started_at="2025-01-01T00:00:00Z", finished_at="2025-01-01T00:00:01Z")
        frames = {}
        for name, keys in GRAINS.items():
            if name == "mart_pipeline_health":
                frames[name] = pipeline_health(spark, [receipt], silver)
            else:
                frames[name] = spark.createDataFrame(
                    [tuple("fixture" for _ in keys)], ", ".join(k + " string" for k in keys))

        def reconcile(name, observed):
            expected = 2 if name == "mart_pipeline_health" else 1
            return {"gate": "PASS" if observed.count() == expected else "FAIL",
                    "expected": expected}

        root = tmp_path / "gold"
        args = (spark, root, frames, silver, "silver-hash")
        cutoff = "2025-02-01T03:00:00Z"
        with pytest.raises(ValueError, match="business reconciliation"):
            materialize_gold(*args, "G-fail", cutoff, lambda n, f: {"gate": "FAIL"})
        assert not (root / "publication.json").exists()
        first = materialize_gold(*args, "G1", cutoff, reconcile)
        assert first["publication_changed"] and len(first["products"]) == 6
        replay = materialize_gold(*args, "G2", cutoff, reconcile)
        assert not replay["publication_changed"]
        assert replay["products"] == first["products"]
        assert json.loads((root / "publication.json").read_text())["run_id"] == "G1"
        with pytest.raises(ValueError, match="stale"):
            materialize_gold(spark, root, frames, dict(silver, input_bronze_version=22),
                             "old", "G3", cutoff, reconcile)
        bad = dict(frames)
        name = "mart_operating_costs"
        bad[name] = frames[name].union(frames[name])
        with pytest.raises(ValueError, match="duplicate"):
            materialize_gold(spark, root, bad, silver, "silver-hash", "G4", cutoff, reconcile)
        assert json.loads((root / "publication.json").read_text())["run_id"] == "G1"
    finally:
        spark.stop()

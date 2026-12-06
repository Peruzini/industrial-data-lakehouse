import json

import pytest

from industrial_lakehouse.gold_ops.health import bronze_health, silver_health
from industrial_lakehouse.gold_ops.publication import PRODUCTS, pinned_inputs, publish_gold, read_pinned
from industrial_lakehouse.spark import create_local_session


def test_pinned_version_and_guard(tmp_path):
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        root = tmp_path / "silver"
        root.mkdir()
        path = root / "site"
        spark.createDataFrame([("N",)], "site_id string").write.format("delta").save(str(path))
        spark.createDataFrame([("S",)], "site_id string").write.format("delta").mode(
            "overwrite").save(str(path))
        manifest = dict(gate="PASS", run_id="S1", tables={"site": 0, "equipment_history": 0},
                        accepted_counts={"site": 1}, rejected_events=1, snapshot_input=2,
                        input_bronze_version=4)
        (root / "publication.json").write_text(json.dumps(manifest))
        pinned, digest = pinned_inputs(root, {"contracts": [{"entity": "site"}]})
        assert read_pinned(spark, root, pinned, "site").first().site_id == "N"
        assert silver_health(pinned)["accepted_count"] == 1
        gold = dict(gate="PASS", run_id="G1", silver_manifest_hash=digest,
                    products={p: dict(gate="PASS", version=0, count=1) for p in PRODUCTS})
        out = tmp_path / "gold.json"
        with pytest.raises(ValueError, match="blocked"):
            publish_gold(out, gold, verified=False)
        assert publish_gold(out, gold, verified=True)
        assert not publish_gold(out, gold, verified=True)
        with pytest.raises(ValueError, match="incomplete"):
            publish_gold(out, dict(gold, products={}), verified=True)
    finally:
        spark.stop()


def test_receipt_health():
    r = dict(run_id="B1", status="SUCCESS", input_count=3, inserted_count=2,
             replay_count=1, rejected_count=0, conflict_count=0, output_version=2,
             started_at="2025-01-01T00:00:00Z", finished_at="2025-01-01T00:00:01Z")
    assert bronze_health([r])[0]["duration_seconds"] == 1
    with pytest.raises(ValueError, match="duplicate"):
        bronze_health([r, r])

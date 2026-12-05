import json
from pathlib import Path

from industrial_lakehouse.gold_dimensions.physical import build_dimensions, build_facts
from industrial_lakehouse.silver.typed_tables import META, persist_verified, typed_frame
from industrial_lakehouse.simulation.catalog import catalog
from industrial_lakehouse.spark import create_local_session


def test_physical_19_tables(tmp_path):
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        data = catalog()
        specs = {s["entity"]: s for s in json.loads(
            (Path(__file__).resolve().parents[2] / "contracts/registry-v0.2.json").read_text()
        )["contracts"]}
        frames = {}
        for entity, rows in data.items():
            frames[entity] = typed_frame(spark, specs[entity], [
                ({k: f"{entity}-{i}-{k}" for k in META}, row)
                for i, row in enumerate(rows)
            ])
        histories = [(r["equipment_id"], "V-" + r["equipment_id"], r["updated_at"], None,
                      True, json.dumps({k: r[k] for k in ("site_id", "status", "criticality")}))
                     for r in data["equipment"]]
        from pyspark.sql import functions as F
        frames["equipment_history"] = spark.createDataFrame(histories,
            "asset_id string, version_id string, valid_from string, valid_to string, "
            "is_current boolean, values_json string").withColumn(
                "valid_from", F.to_timestamp("valid_from")).withColumn(
                    "valid_to", F.to_timestamp("valid_to"))
        dims = build_dimensions(spark, frames, "2025-01-01", "2025-01-30")
        facts = build_facts(frames, dims)
        assert len(dims) == 10 and len(facts) == 9
        counts = {}
        for name, frame in (dims | facts).items():
            counts[name] = persist_verified(spark, frame, tmp_path / name)["count"]
        assert counts["dim_equipment"] == 20 and counts["dim_date"] == 30
        assert counts["fact_telemetry"] == 14400
        assert counts["fact_production"] == 180
        assert counts["fact_cost"] == 30
        assert counts["fact_equipment_shift"] == 1800
        assert facts["fact_telemetry"].where("equipment_sk IS NULL").count() == 0
        print("W03_D_EVIDENCE=" + json.dumps(counts, sort_keys=True))
    finally:
        spark.stop()

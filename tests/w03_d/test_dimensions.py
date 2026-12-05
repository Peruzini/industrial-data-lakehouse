import pytest
from pyspark.sql import functions as F

from industrial_lakehouse.gold_dimensions.model import equipment_as_of, keyed, operational_date
from industrial_lakehouse.spark import create_local_session


def test_keys_and_asof(tmp_path):
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        dim = spark.createDataFrame([("N",), ("S",)], "site_id string")
        keys = keyed(dim, ["site_id"], "site_sk")
        assert keys.select("site_sk").distinct().count() == 2
        with pytest.raises(ValueError, match="duplicate"):
            keyed(dim.union(dim), ["site_id"], "site_sk")
        history = spark.createDataFrame([
            ("A", "v1", "2025-01-01 03:00:00", "2025-01-02 03:00:00", '{"site_id":"N"}'),
            ("A", "v2", "2025-01-02 03:00:00", None, '{"site_id":"S"}'),
        ], "asset_id string, version_id string, valid_from string, valid_to string, values_json string")
        history = history.withColumn("valid_from", F.to_timestamp("valid_from")).withColumn(
            "valid_to", F.to_timestamp("valid_to"))
        facts = spark.createDataFrame([("e", "A", "2025-01-02 03:00:00")],
                                      "event_identity string, equipment_id string, event_timestamp string")
        facts = facts.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        joined = equipment_as_of(facts, history)
        assert joined.first().equipment_sk == "v2"
        assert joined.first().historical_site_id == "S"
        assert str(joined.select(operational_date("event_timestamp")).first()[0]) == "2025-01-02"
        with pytest.raises(ValueError, match="ambiguous"):
            equipment_as_of(facts, history.union(history))
    finally:
        spark.stop()

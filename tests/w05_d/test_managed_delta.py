from decimal import Decimal

import pytest

from industrial_lakehouse.platforms.managed_delta import publish_snapshot, read_version
from industrial_lakehouse.platforms.naming import qualified, snapshot_table
from industrial_lakehouse.spark import create_local_session


def test_safe_names():
    assert qualified("workspace", "industrial_dev", "run_bronze_raw") == (
        "`workspace`.`industrial_dev`.`run_bronze_raw`")
    assert snapshot_table("gold", "mart_cost", "q04") == "q04_gold_mart_cost"
    with pytest.raises(ValueError):
        qualified("a; DROP TABLE x")
    with pytest.raises(ValueError):
        snapshot_table("source", "x", "run")


def test_real_named_delta_and_replay(tmp_path):
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        spark.sql("CREATE DATABASE IF NOT EXISTS industrial_dev_w05")
        target = ("industrial_dev_w05", "q04_gold_test")
        data = spark.sql("SELECT 1 AS id, CAST(12.34 AS DECIMAL(12,2)) AS amount, "
                         "DATE '2025-01-01' AS operational_date, CAST(NULL AS STRING) AS note")
        first = publish_snapshot(spark, target, data)
        assert first["gate"] == "PASS" and first["count"] == 1 and first["created"]
        replay = publish_snapshot(spark, target, data, replay=True)
        assert not replay["created"] and replay["version"] == first["version"]
        assert read_version(spark, target, first["version"]).first()["amount"] == Decimal("12.34")
        with pytest.raises(ValueError, match="already exists"):
            publish_snapshot(spark, target, data)
        with pytest.raises(ValueError, match="readback"):
            publish_snapshot(spark, target, data.withColumn("id", data.id + 1), replay=True)
    finally:
        spark.stop()

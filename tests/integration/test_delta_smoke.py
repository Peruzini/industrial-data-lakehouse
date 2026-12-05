"""Actual Delta write, read, merge and business-state idempotence."""
from delta.tables import DeltaTable
import pytest

from industrial_lakehouse.spark import create_local_session


@pytest.mark.integration
def test_delta_roundtrip_and_idempotent_merge(tmp_path):
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        path = str(tmp_path / "equipment")
        schema = "equipment_id string, status string, version int"
        spark.createDataFrame([("E001", "ACTIVE", 1)], schema).write.format("delta").save(path)
        assert spark.read.format("delta").load(path).count() == 1
        changes = spark.createDataFrame(
            [("E001", "INACTIVE", 2), ("E002", "ACTIVE", 1)], schema
        )
        for _ in range(2):
            (
                DeltaTable.forPath(spark, path).alias("target")
                .merge(changes.alias("source"), "target.equipment_id = source.equipment_id")
                .whenMatchedUpdateAll(condition="source.version > target.version")
                .whenNotMatchedInsertAll()
                .execute()
            )
            rows = spark.read.format("delta").load(path).orderBy("equipment_id").collect()
            assert [tuple(row) for row in rows] == [
                ("E001", "INACTIVE", 2), ("E002", "ACTIVE", 1)
            ]
        assert spark.read.format("delta").option("versionAsOf", 0).load(path).count() == 1
    finally:
        spark.stop()

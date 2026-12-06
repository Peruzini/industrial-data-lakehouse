from decimal import Decimal

import pytest

from industrial_lakehouse.platforms.portable_snapshot import export_table, import_table
from industrial_lakehouse.platforms.managed_delta import read_version
from industrial_lakehouse.spark import create_local_session


def test_real_pinned_parquet_transfer(tmp_path):
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        spark.sql("CREATE DATABASE IF NOT EXISTS industrial_dev_transfer")
        source = tmp_path / "source"
        original = spark.sql("SELECT 1 AS id, CAST(123.45 AS DECIMAL(12,2)) AS amount "
                             "UNION ALL SELECT 1, CAST(123.45 AS DECIMAL(12,2))")
        original.write.format("delta").save(str(source))
        spark.sql("SELECT 2 AS id, CAST(0 AS DECIMAL(12,2)) AS amount").write.format(
            "delta").mode("overwrite").save(str(source))
        pinned = spark.read.format("delta").option("versionAsOf", 0).load(str(source))
        target = tmp_path / "transfer"
        entry = export_table(spark, pinned, target, layer="gold", name="fact_cost", source_version=0)
        assert entry["count"] == 2 and entry["source_version"] == 0
        namespace = ("industrial_dev_transfer",)
        first = import_table(spark, target, str(target), entry, namespace, "q04")
        replay = import_table(spark, target, str(target), entry, namespace, "q04", replay=True)
        assert first["count"] == 2 and not replay["created"]
        assert first["version"] == replay["version"]
        rows = read_version(spark, (*namespace, "q04_gold_fact_cost"), first["version"]).collect()
        assert [row.amount for row in rows] == [Decimal("123.45")] * 2
        path = target / next(iter(entry["files"]))
        path.write_bytes(b"tampered")
        with pytest.raises(ValueError, match="checksum"):
            import_table(spark, target, str(target), entry, namespace, "q04", replay=True)
    finally:
        spark.stop()

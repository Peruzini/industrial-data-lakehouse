import json

import pytest

from industrial_lakehouse.silver_history.delta_history import EVENT_SCHEMA, reconcile
from industrial_lakehouse.spark import create_local_session


def ev(asset, day, seq, operation, values):
    return asset, f"2025-01-{day:02}T00:00:00Z", seq, operation, json.dumps(values)


@pytest.mark.integration
def test_incremental_history_real_delta(tmp_path):
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        initial = {"site_id": "N01", "status": "ACTIVE", "criticality": "HIGH"}
        a = ev("A", 1, 1, "INSERT", initial)
        b = ev("B", 1, 1, "INSERT", initial)
        update = ev("A", 10, 2, "UPDATE", {"status": "INACTIVE"})
        events = [a, b, update]
        path = tmp_path / "history"
        keys = spark.createDataFrame([("A",), ("B",)], "asset_id string")
        first = reconcile(spark, spark.createDataFrame(events, EVENT_SCHEMA), keys, path)
        assert first["history_rows"] == 3
        late = ev("A", 5, 3, "UPDATE", {"criticality": "LOW"})
        delete = ev("A", 20, 4, "DELETE", {})
        events += [late, delete, late]
        affected = spark.createDataFrame([("A",)], "asset_id string")
        second = reconcile(spark, spark.createDataFrame(events, EVENT_SCHEMA), affected, path)
        assert second["history_rows"] == 3
        frame = spark.read.format("delta").load(str(path))
        assert frame.count() == 4
        assert frame.where("asset_id = 'A' AND is_current").count() == 0
        assert frame.where("asset_id = 'B' AND is_current").count() == 1
        rows = frame.where("asset_id = 'A'").orderBy("valid_from").collect()
        assert rows[0].valid_to == rows[1].valid_from
        assert rows[1].valid_to == rows[2].valid_from
        assert json.loads(rows[1].values_json)["criticality"] == "LOW"
        replay = reconcile(spark, spark.createDataFrame(list(reversed(events)), EVENT_SCHEMA),
                           affected, path)
        assert replay["version"] == second["version"]
    finally:
        spark.stop()

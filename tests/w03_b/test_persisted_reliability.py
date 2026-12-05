"""Reconcile dev reliability/backlog Delta rows with independent arithmetic."""
import json
from pathlib import Path

from industrial_lakehouse.gold_reliability.coverage import daily_site, expected_daily
from industrial_lakehouse.gold_reliability.marts import maintenance_backlog, reliability
from industrial_lakehouse.silver.typed_tables import META, persist_verified, typed_frame
from industrial_lakehouse.simulation.catalog import catalog
from industrial_lakehouse.spark import create_local_session
from pyspark.sql import functions as F


def test_dev_reliability_delta(tmp_path):
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        data = catalog()
        specs = {s["entity"]: s for s in json.loads(
            (Path(__file__).resolve().parents[2] / "contracts/registry-v0.2.json").read_text()
        )["contracts"]}

        def frame(e):
            return typed_frame(spark, specs[e], [
                ({k: f"{e}-{i}-{k}" for k in META}, row) for i, row in enumerate(data[e])
            ])

        asset = data["equipment"][0]["equipment_id"]
        shifts = frame("equipment_shift").where(
            ~((F.col("equipment_id") == asset) &
              (F.to_date(F.from_utc_timestamp("shift_start", "America/Sao_Paulo")) == "2025-01-20")))
        downtime = frame("downtime_event")
        failures = frame("failure_event")
        expected = expected_daily(spark, frame("equipment").select("equipment_id"),
                                  "2025-01-01", "2025-01-30")
        result = reliability(shifts, downtime, failures, expected)
        site = daily_site(shifts.withColumn("site_id", F.lit("N01")),
                          failures.withColumn("site_id", F.lit("N01")))
        result = result.join(site, ["equipment_id", "operational_date"], "left")
        assert persist_verified(spark, result, tmp_path / "reliability")["count"] == 600
        assert result.where("NOT coverage_complete").count() == 1
        row = result.where((F.col("equipment_id") == asset)
                           & (F.col("operational_date") == "2025-01-20")).first()
        assert row.accepted_shifts == 0 and row.missing_shifts == 3 and row.availability is None
        expected_operating = sum(r["operating_minutes"] for r in data["equipment_shift"]
            if not (r["equipment_id"] == asset and r["shift_start"].startswith("2025-01-20")))
        assert result.groupBy().sum("operating_minutes").first()[0] == expected_operating
        backlog = maintenance_backlog(frame("work_order"), "2025-02-01")
        assert persist_verified(spark, backlog, tmp_path / "backlog")["count"] == 60
        assert backlog.where("is_open").count() == 0
        assert result.where("mttr_hours IS NOT NULL").count() == 0
        print("W03_B_EVIDENCE=" + json.dumps({"days": 600, "missing_days": 1, "orders": 60}))
    finally:
        spark.stop()

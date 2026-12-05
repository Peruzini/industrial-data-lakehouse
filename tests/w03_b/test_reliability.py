from pyspark.sql import functions as F

from industrial_lakehouse.gold_reliability.marts import maintenance_backlog, reliability
from industrial_lakehouse.spark import create_local_session


def test_overlap_and_coverage(tmp_path):
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        shifts = spark.createDataFrame([
            ("A", "2025-01-01 03:00:00", 480, 360),
            ("A", "2025-01-01 11:00:00", 480, 360),
            ("A", "2025-01-01 19:00:00", 480, 480),
            ("B", "2025-01-01 03:00:00", 480, 400),
        ], "equipment_id string, shift_start string, scheduled_minutes int, operating_minutes int")
        shifts = shifts.withColumn("shift_start", F.to_timestamp("shift_start"))
        down = spark.createDataFrame([
            ("A", "2025-01-01 09:00:00", "2025-01-01 12:00:00"),
            ("A", "2025-01-01 10:00:00", "2025-01-01 13:00:00"),
        ], "equipment_id string, start_at string, end_at string")
        down = down.withColumn("start_at", F.to_timestamp("start_at")).withColumn(
            "end_at", F.to_timestamp("end_at"))
        failures = spark.createDataFrame([("A", "F1", "2025-01-01 10:00:00", True)],
            "equipment_id string, failure_event_id string, occurred_at string, eligible_for_mtbf boolean")
        failures = failures.withColumn("occurred_at", F.to_timestamp("occurred_at"))
        rows = {r.equipment_id: r for r in reliability(shifts, down, failures).collect()}
        assert rows["A"].available_minutes == 1200
        assert rows["A"].coverage_complete and rows["A"].mtbf_hours == 20
        assert rows["B"].availability is None and not rows["B"].coverage_complete
        assert rows["A"].mttr_hours is None
        orders = spark.createDataFrame([("W1", "A", "OPEN"), ("W2", "B", "CLOSED")],
                                       "work_order_id string, equipment_id string, status string")
        backlog = {r.work_order_id: r for r in maintenance_backlog(orders, "2025-02-01").collect()}
        assert backlog["W1"].remaining_labor_hours is None
        assert backlog["W2"].remaining_labor_hours == 0
    finally:
        spark.stop()

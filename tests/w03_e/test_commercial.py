from decimal import Decimal

from pyspark.sql import functions as F

from industrial_lakehouse.gold_commercial.marts import (
    executive_operations, operating_costs, production_performance,
)
from industrial_lakehouse.spark import create_local_session


def test_three_mart_primitives(tmp_path):
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        actual = spark.createDataFrame([
            ("N", "EXTRACTION", "2025-01-01 03:00:00", "DRY", Decimal("100"), 400),
            ("N", "EXTRACTION", "2025-01-01 11:00:00", "DRY", Decimal("200"), 400),
        ], "site_id string, process_id string, shift_start string, measurement_basis string, "
           "produced_tons decimal(18,3), operating_minutes int")
        actual = actual.withColumn("shift_start", F.to_timestamp("shift_start"))
        targets = spark.createDataFrame([
            ("N", "EXTRACTION", "2025-01-01 03:00:00", "DRY", Decimal("80"), 1, "2024-12-30"),
            ("N", "EXTRACTION", "2025-01-01 03:00:00", "DRY", Decimal("120"), 2, "2025-02-01"),
            ("N", "EXTRACTION", "2025-01-01 11:00:00", "DRY", Decimal("220"), 1, "2024-12-30"),
        ], "site_id string, process_id string, shift_start string, measurement_basis string, "
           "target_tons decimal(18,3), plan_version int, approved_at string")
        targets = targets.withColumn("shift_start", F.to_timestamp("shift_start")).withColumn(
            "approved_at", F.to_timestamp("approved_at"))
        cutoff = "2025-01-31T23:59:59Z"
        result = production_performance(actual, targets, cutoff)
        assert result.count() == 2
        day = executive_operations(result).first()
        assert day.actual_tons == Decimal("300") and day.target_tons == Decimal("300")
        assert day.adherence == 1
        costs = spark.createDataFrame([
            ("C1", "N", "CC", "2025-01-05", "BRL", Decimal("100.25")),
            ("C2", "N", "CC", "2025-01-06", "BRL", Decimal("-25.25")),
        ], "transaction_id string, site_id string, cost_center_id string, posting_date string, "
           "currency string, amount decimal(18,2)")
        costs = costs.withColumn("posting_date", F.to_date("posting_date"))
        budgets = spark.createDataFrame([
            ("N", "CC", "2025-01-01", "BRL", Decimal("80"), 1, "2024-12-31"),
        ], "site_id string, cost_center_id string, month string, currency string, "
           "amount decimal(18,2), plan_version int, approved_at string")
        budgets = budgets.withColumn("month", F.to_date("month")).withColumn(
            "approved_at", F.to_timestamp("approved_at"))
        row = operating_costs(costs, budgets, cutoff).first()
        assert row.actual_cost == Decimal("75") and row.budget_variance == Decimal("-5")
        assert row.cost_per_ton is None
    finally:
        spark.stop()

"""Reconcile actual Delta commercial outputs to independent Decimal totals."""
from decimal import Decimal
import json
from pathlib import Path

from industrial_lakehouse.gold_commercial.marts import (
    executive_operations, operating_costs, production_performance,
)
from industrial_lakehouse.silver.typed_tables import META, persist_verified, typed_frame
from industrial_lakehouse.simulation.catalog import catalog
from industrial_lakehouse.spark import create_local_session


def test_dev_commercial_delta(tmp_path):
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

        cutoff = "2025-02-01T03:00:00Z"
        perf = production_performance(frame("production_shift"), frame("production_target"), cutoff)
        executive = executive_operations(perf)
        costs = operating_costs(frame("cost_transaction"), frame("operating_budget"), cutoff)
        result = {}
        for name, f in (("production", perf), ("executive", executive), ("cost", costs)):
            result[name] = persist_verified(spark, f, tmp_path / name)["count"]
        assert result == {"production": 180, "executive": 60, "cost": 1}
        for process in ("EXTRACTION", "CRUSHING"):
            expected = sum(Decimal(r["produced_tons"]) for r in data["production_shift"]
                           if r["process_id"] == process)
            actual = executive.where(f"process_id = '{process}'").groupBy().sum("actual_tons").first()[0]
            assert actual == expected
        assert perf.where("match_status != 'MATCHED' OR baseline_version != 1").count() == 0
        row = costs.first()
        assert row.actual_cost == sum(Decimal(r["amount"]) for r in data["cost_transaction"])
        assert row.budget_cost == Decimal("35000.00")
        assert row.budget_variance == Decimal("1000.00")
        assert row.cost_per_ton is None
        print("W03_E_EVIDENCE=" + json.dumps(dict(result, actual_cost=str(row.actual_cost),
                                               budget_variance=str(row.budget_variance))))
    finally:
        spark.stop()

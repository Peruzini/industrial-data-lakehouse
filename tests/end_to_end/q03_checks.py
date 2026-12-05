"""Q03 assertions on actual Delta readback, independent of transformation code."""
import json
from decimal import Decimal

from q03_oracle import expected_marts

from industrial_lakehouse.gold.pipeline import run_gold


def verify_gold(spark, tmp_path, registry, data, asset, start, end, silver, receipts_dir):
    production, target, daily, failures, orders = expected_marts(data, asset, start, end)
    receipts = [json.loads(path.read_text()) for path in sorted(receipts_dir.glob("*.json"))]
    totals = {}

    def reconcile(name, frame):
        rows = frame.collect()
        if name == "mart_executive_operations":
            assert len(rows) == len(production) == 60
            for r in rows:
                key = (r.site_id, r.operational_date, r.process_id, r.measurement_basis)
                assert r.actual_tons == production[key] and r.target_tons == target[key]
                assert r.variance_tons == production[key] - target[key]
                assert abs(float(r.adherence) - float(production[key] / target[key])) < 1e-5
                assert r.coverage_complete and r.shift_rows == 3
            totals["production_by_process"] = {
                process: str(sum(value for key, value in production.items() if key[2] == process))
                for process in sorted({key[2] for key in production})}
        elif name == "mart_production_performance":
            expected = {(r["site_id"], r["process_id"], r["shift_start"], r["measurement_basis"]):
                        Decimal(r["produced_tons"]) for r in data["production_shift"]}
            from datetime import timezone
            assert len(rows) == len(expected) == 180
            for r in rows:
                key = (r.site_id, r.process_id,
                       r.shift_start.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z"),
                       r.measurement_basis)
                assert r.produced_tons == expected[key] and r.matched
                assert r.baseline_version == 1 and r.plan_version == 1
        elif name == "mart_operating_costs":
            assert len(rows) == 1
            r = rows[0]
            assert r.actual_cost == sum(Decimal(x["amount"]) for x in data["cost_transaction"])
            assert r.budget_cost == sum(Decimal(x["amount"]) for x in data["operating_budget"])
            assert r.budget_variance == r.actual_cost - r.budget_cost
            assert r.cost_per_ton is None
            totals["actual_cost"] = str(r.actual_cost)
            totals["budget_cost"] = str(r.budget_cost)
            totals["budget_variance"] = str(r.budget_variance)
        elif name == "mart_equipment_reliability":
            assert len(rows) == 600
            incomplete = 0
            missing = 0
            for r in rows:
                key = (r.equipment_id, r.operational_date)
                vals = daily.get(key)
                assert r.eligible_failures == failures.get(key, 0)
                assert r.mttr_hours is None
                if vals is None or vals[3] != 3:
                    incomplete += 1
                    missing += r.missing_shifts
                    assert not r.coverage_complete and r.availability is None
                    assert r.utilization is None and r.mtbf_hours is None
                else:
                    scheduled, available, operating, count = vals
                    assert r.coverage_complete and r.accepted_shifts == count
                    assert r.scheduled_minutes == scheduled and r.available_minutes == available
                    assert r.operating_minutes == operating
                    assert abs(r.availability - available / scheduled) < 1e-9
                    assert abs(r.utilization - operating / available) < 1e-9
                    if r.eligible_failures:
                        assert abs(r.mtbf_hours - operating / 60 / r.eligible_failures) < 1e-9
            assert incomplete == 5 and missing == 15
            totals["incomplete_equipment_days"] = incomplete
            totals["missing_shifts"] = missing
        elif name == "mart_maintenance_backlog":
            assert {r.work_order_id for r in rows} == {r["work_order_id"] for r in orders}
            assert all(not r.is_open and r.remaining_labor_hours == 0 for r in rows)
        elif name == "mart_pipeline_health":
            assert len(rows) == len(receipts) + 1
            bronze = {r.run_id: r for r in rows if r.stage == "bronze"}
            assert set(bronze) == {r["run_id"] for r in receipts}
            for receipt in receipts:
                r = bronze[receipt["run_id"]]
                assert r.input_count == receipt["input_count"]
                assert r.accepted_count == receipt["inserted_count"]
                assert r.replay_count == receipt["replay_count"]
            s = next(r for r in rows if r.stage == "silver")
            assert (s.input_count, s.accepted_count, s.rejected_count) == (18576, 18419, 157)
        else:
            raise ValueError("unrecognized mart")
        return {"gate": "PASS", "reconciled_rows": len(rows)}

    kwargs = dict(start_date="2025-01-01", end_date="2025-01-30",
                  reference_date="2025-02-01", cutoff="2025-02-01T03:00:00Z",
                  reconcile=reconcile)
    root = tmp_path / "gold"
    first = run_gold(spark, silver, registry, root, receipts, run_id="gold-initial", **kwargs)
    assert first["publication_changed"] and len(first["products"]) == 6
    assert len(first["dimensional_tables"]) == 19
    assert first["dimensional_tables"]["dim_equipment"]["count"] == 22
    assert first["dimensional_tables"]["fact_telemetry"]["count"] == 14280
    assert first["dimensional_tables"]["fact_equipment_shift"]["count"] == 1785
    replay = run_gold(spark, silver, registry, root, receipts, run_id="gold-replay", **kwargs)
    assert not replay["publication_changed"]
    assert replay["products"] == first["products"]
    assert replay["dimensional_tables"] == first["dimensional_tables"]
    assert json.loads((root / "publication.json").read_text())["run_id"] == "gold-initial"
    return dict(totals, gold_tables=25, silver_manifest_hash=first["silver_manifest_hash"],
                source_bronze_version=first["input_bronze_version"],
                dimensions_facts=first["dimensional_tables"], marts=first["products"],
                publication_replay_noop=True)

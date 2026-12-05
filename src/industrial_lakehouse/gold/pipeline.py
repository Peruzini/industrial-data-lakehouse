"""Dev Gold orchestration over an immutable Silver publication."""
import json

from pyspark.sql import functions as F

from industrial_lakehouse.gold_commercial.marts import (
    executive_operations, operating_costs, production_performance,
)
from industrial_lakehouse.gold_dimensions.physical import FACTS, build_dimensions, build_facts
from industrial_lakehouse.gold_ops.materialize import materialize_gold, pipeline_health
from industrial_lakehouse.gold_ops.publication import pinned_inputs, read_pinned
from industrial_lakehouse.gold_reliability.coverage import daily_site, expected_daily
from industrial_lakehouse.gold_reliability.marts import maintenance_backlog, reliability
from industrial_lakehouse.silver.typed_tables import persist_verified


def run_gold(spark, silver_root, registry_path, gold_root, receipts, *,
             start_date, end_date, reference_date, cutoff, run_id, reconcile):
    """Single-writer dev gate; callback independently verifies each published mart.

    All 25 versions are exposed together by a local manifest, not a multi-table
    transaction. A failed attempt can leave physical versions unpublished.
    Consumers must read the pinned versions, never mutable latest.
    """
    registry = json.loads(registry_path.read_text())
    silver, digest = pinned_inputs(silver_root, registry)
    gold_root.mkdir(parents=True, exist_ok=True)
    prior_path = gold_root / "publication.json"
    if prior_path.exists():
        prior = json.loads(prior_path.read_text())
        if prior["input_bronze_version"] > silver["input_bronze_version"]:
            raise ValueError("stale Silver input")
    inputs = {name: read_pinned(spark, silver_root, silver, name)
              for name in silver["tables"] if name != "quarantine"}
    for entity, count in silver["accepted_counts"].items():
        if inputs[entity].count() != count:
            raise ValueError("Silver version count mismatch: " + entity)
    dimensions = build_dimensions(spark, inputs, start_date, end_date)
    facts = build_facts(inputs, dimensions)
    physical = {}
    persisted = {}
    for name, frame in (dimensions | facts).items():
        result = persist_verified(spark, frame, gold_root / name)
        if name.startswith("fact_"):
            source = FACTS[name.removeprefix("fact_")][0]
            if result["count"] != silver["accepted_counts"][source]:
                raise ValueError("fact source count mismatch: " + name)
        physical[name] = result
        persisted[name] = (spark.read.format("delta").option("versionAsOf", result["version"])
                           .load(str(gold_root / name)))
    # Marts are built from the verified physical facts, not the mutable Silver latest.
    p = production_performance(persisted["fact_production"],
                               persisted["fact_target_revision"], cutoff)
    exec_mart = executive_operations(p)
    # Explicit dev schedule policy: 3 shifts per day for each declared process.
    # A missing whole day or a both-sides absent shift blocks this dev product.
    expected_days = persisted["dim_date"].select("operational_date").crossJoin(
        persisted["dim_site"].select("site_id")).crossJoin(
        persisted["dim_process"].select("process_id"))
    observed_days = exec_mart.select("site_id", "process_id", "operational_date").distinct()
    if expected_days.join(observed_days, ["site_id", "process_id", "operational_date"],
                          "left_anti").take(1) or exec_mart.where("shift_rows != 3").take(1):
        raise ValueError("incomplete dev production schedule")
    shifts = persisted["fact_equipment_shift"]
    failures = persisted["fact_failure"]
    schedule = expected_daily(spark, inputs["equipment"].select("equipment_id"),
                              start_date, end_date)
    rel = reliability(shifts, persisted["fact_downtime"], failures, schedule)
    rel = rel.join(daily_site(shifts, failures), ["equipment_id", "operational_date"], "left")
    # Preserve source coverage in the health mart; no invented MTTR or allocation.
    marts = {
        "mart_production_performance": p,
        "mart_executive_operations": exec_mart,
        "mart_equipment_reliability": rel,
        "mart_maintenance_backlog": maintenance_backlog(
            persisted["fact_work_order"], reference_date),
        "mart_operating_costs": operating_costs(
            persisted["fact_cost"], persisted["fact_budget_revision"], cutoff),
        "mart_pipeline_health": pipeline_health(spark, receipts, silver),
    }
    # Validate actual source receipt reconciliation before publishing.
    health = marts["mart_pipeline_health"]
    if health.where((F.col("stage") == "silver") &
                    (F.col("input_count") != F.col("accepted_count") + F.col("rejected_count"))).take(1):
        raise ValueError("Silver health reconciliation failed")
    return materialize_gold(spark, gold_root, marts, silver, digest, run_id,
                            cutoff, reconcile, dimensional_versions=physical)

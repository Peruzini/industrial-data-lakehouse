"""Recompute Gold from named pinned Silver tables using Spark Connect public APIs.

No path DeltaTable, SparkContext, RDD, local SparkSession creation, or overwrite.
Reference snapshot health uses original receipts, not newly invented ingestion metrics.
"""
import json
from pathlib import Path

from pyspark.sql import functions as F

from industrial_lakehouse.gold_commercial.marts import (
    executive_operations, operating_costs, production_performance,
)
from industrial_lakehouse.gold_dimensions.physical import FACTS, build_dimensions, build_facts
from industrial_lakehouse.gold_ops.materialize import GRAINS, pipeline_health, verify_grain
from industrial_lakehouse.gold_reliability.coverage import daily_site, expected_daily
from industrial_lakehouse.gold_reliability.marts import maintenance_backlog, reliability
from industrial_lakehouse.orchestration.dev_reconcile import reconcile_dev
from industrial_lakehouse.platforms.managed_delta import equal_rows, publish_snapshot, read_version
from industrial_lakehouse.platforms.naming import qualified, snapshot_table
from industrial_lakehouse.platforms.portable_snapshot import digest, validate_evidence


def transform_marts(spark, inputs, persisted, receipts, silver, *,
                    start_date, end_date, reference_date, cutoff):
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
    return marts


def run_native_gold(spark, directory, namespace, migration_key, native_key, migration,
                    manifest_sha256, *, replay=False):
    directory = Path(directory)
    if migration_key == native_key or not namespace[-1].startswith("industrial_dev"):
        raise ValueError("dedicated namespace and separate native run key required")
    manifest_path = directory / "snapshot-manifest.json"
    if digest(manifest_path) != manifest_sha256:
        raise ValueError("manifest hash mismatch")
    manifest = json.loads(manifest_path.read_text())
    root, silver = validate_evidence(directory, manifest)
    if (migration.get("gate") != "PASS" or migration.get("manifest_sha256") != manifest_sha256
            or migration.get("release_hash") != manifest["release_hash"]):
        raise ValueError("uncertified migration")
    by_key = {(r["layer"], r["dataset"]): r for r in migration["tables"]}
    expected = {(r["layer"], r["dataset"]): r for r in manifest["tables"]}
    if len(by_key) != 47 or len(migration["tables"]) != 47 or by_key.keys() != expected.keys():
        raise ValueError("missing migrated tables")

    def read(layer, name):
        item = by_key[layer, name]
        entry = expected[layer, name]
        parts = (*namespace, snapshot_table(layer, name, migration_key))
        if (item["table"] != qualified(*parts) or item["gate"] != "PASS"
                or item["source_version"] != entry["source_version"]
                or item["count"] != entry["count"]):
            raise ValueError("migration mapping mismatch")
        frame = read_version(spark, parts, item["version"])
        if frame.count() != entry["count"]:
            raise ValueError("migrated table count mismatch")
        return frame

    inputs = {name: read("silver", name) for name in silver["tables"] if name != "quarantine"}
    receipts = [json.loads(p.read_text()) for p in sorted((root / "bronze-receipts").glob("*.json"))]
    reconcile = reconcile_dev(receipts)
    start_date, end_date = "2025-01-01", "2025-01-30"
    reference_date, cutoff = "2025-02-01", "2025-02-01T03:00:00Z"
    # Timestamp semantics are pinned, not implicitly inherited from session locale.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    dimensions = build_dimensions(spark, inputs, start_date, end_date)
    facts = build_facts(inputs, dimensions)
    results, persisted = {}, {}

    def save(name, frame):
        reference = read("gold", name)
        if not equal_rows(frame, reference):
            raise ValueError("native/reference parity mismatch: " + name)
        parts = (*namespace, snapshot_table("gold", name, native_key))
        item = publish_snapshot(spark, parts, frame, replay=replay)
        observed = read_version(spark, parts, item["version"])
        results[name] = dict(item, reference_version=by_key["gold", name]["version"],
                             parity="PASS")
        return observed

    for name, frame in (dimensions | facts).items():
        persisted[name] = save(name, frame)
        if name.startswith("fact_"):
            source = FACTS[name.removeprefix("fact_")][0]
            if results[name]["count"] != silver["accepted_counts"][source]:
                raise ValueError("native fact count mismatch")
    marts = transform_marts(spark, inputs, persisted, receipts, silver,
                            start_date=start_date, end_date=end_date,
                            reference_date=reference_date, cutoff=cutoff)
    for name, frame in marts.items():
        verify_grain(frame, GRAINS[name])
        observed = save(name, frame)
        if reconcile(name, observed)["gate"] != "PASS":
            raise ValueError("native business reconciliation failed")
    if len(results) != 25:
        raise ValueError("incomplete native Gold")
    return dict(gate="PASS", scope="native_gold_from_migrated_silver",
                source_release_hash=manifest["release_hash"], manifest_sha256=manifest_sha256,
                tables=results, mart_rows=sum(results[n]["count"] for n in marts))

"""Versioned Gold Delta persistence, product grain checks and manifest guard."""
from datetime import datetime, timedelta
import json

from pyspark.sql import functions as F

from industrial_lakehouse.gold_ops.health import bronze_health, silver_health
from industrial_lakehouse.gold_ops.publication import PRODUCTS, publish_gold
from industrial_lakehouse.silver.typed_tables import persist_verified

GRAINS = {
    "mart_executive_operations": ["site_id", "operational_date", "process_id", "measurement_basis"],
    "mart_production_performance": ["site_id", "process_id", "shift_start", "measurement_basis"],
    "mart_equipment_reliability": ["equipment_id", "operational_date"],
    "mart_maintenance_backlog": ["work_order_id", "reference_date"],
    "mart_operating_costs": ["site_id", "cost_center_id", "month", "currency"],
    "mart_pipeline_health": ["stage", "run_id"],
}


def pipeline_health(spark, receipts, silver_manifest):
    rows = bronze_health(receipts) + [silver_health(silver_manifest)]
    schema = (
        "stage string, run_id string, status string, input_count long, accepted_count long, "
        "replay_count long, rejected_count long, conflict_count long, duration_seconds double, "
        "output_version long, input_bronze_version long"
    )
    fields = [part.strip().split()[0] for part in schema.split(",")]
    return spark.createDataFrame([tuple(row.get(key) for key in fields) for row in rows], schema)


def verify_grain(frame, keys):
    if not set(keys) <= set(frame.columns):
        raise ValueError("missing product grain")
    null = F.lit(False)
    for key in keys:
        null = null | F.col(key).isNull()
    if frame.where(null).take(1):
        raise ValueError("null product grain")
    if frame.groupBy(*keys).count().where("count > 1").take(1):
        raise ValueError("duplicate product grain")


def materialize_gold(spark, root, frames, silver_manifest, digest, run_id, cutoff,
                     reconcile, *, dimensional_versions=None):
    """All six products, verified readback and independent reconciliation callback.

    Only advances publication after all checks; partial physical writes may
    remain but are not exposed by the previous immutable version map.
    """
    if set(frames) != PRODUCTS:
        raise ValueError("incomplete Gold products")
    if datetime.fromisoformat(cutoff).utcoffset() != timedelta(0):
        raise ValueError("UTC cutoff required")
    path = root / "publication.json"
    prior = json.loads(path.read_text()) if path.exists() else None
    bronze_version = silver_manifest["input_bronze_version"]
    if prior:
        if bronze_version < prior["input_bronze_version"]:
            raise ValueError("stale Silver input")
        if datetime.fromisoformat(cutoff) < datetime.fromisoformat(prior["cutoff"]):
            raise ValueError("stale Gold cutoff")
        if (bronze_version == prior["input_bronze_version"]
                and digest != prior["silver_manifest_hash"]):
            raise ValueError("conflicting Silver publication")
    for name, frame in frames.items():
        verify_grain(frame, GRAINS[name])
    versions = {}
    for name, frame in sorted(frames.items()):
        result = persist_verified(spark, frame, root / name)
        observed = (spark.read.format("delta").option("versionAsOf", result["version"])
                    .load(str(root / name)))
        evidence = reconcile(name, observed)
        if not isinstance(evidence, dict) or evidence.get("gate") != "PASS":
            raise ValueError("business reconciliation failed: " + name)
        versions[name] = dict(result, gate="PASS", evidence=evidence)
    manifest = dict(gate="PASS", run_id=run_id, silver_manifest_hash=digest,
                    input_bronze_version=bronze_version, cutoff=cutoff, products=versions)
    if dimensional_versions is not None:
        if len(dimensional_versions) != 19:
            raise ValueError("incomplete dimensional publication")
        manifest["dimensional_tables"] = dimensional_versions
    if prior and prior["silver_manifest_hash"] == digest and prior["cutoff"] == cutoff:
        manifest["run_id"] = prior["run_id"]
        if prior != manifest:
            raise ValueError("non-idempotent Gold replay")
    changed = publish_gold(path, manifest, verified=True)
    return dict(manifest, publication_changed=changed)

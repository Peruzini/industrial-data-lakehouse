"""Pinned Silver input and guarded local Gold publication."""
import hashlib
import json

from industrial_lakehouse.operations.state import atomic_json

PRODUCTS = {
    "mart_executive_operations", "mart_production_performance",
    "mart_equipment_reliability", "mart_maintenance_backlog",
    "mart_operating_costs", "mart_pipeline_health",
}


def pinned_inputs(root, registry):
    manifest = json.loads((root / "publication.json").read_text())
    required = {r["entity"] for r in registry["contracts"]} | {"equipment_history"}
    if manifest.get("gate") != "PASS" or not manifest.get("run_id"):
        raise ValueError("Silver input not published")
    versions = manifest["tables"]
    if not required <= set(versions) or any(type(v) is not int or v < 0 for v in versions.values()):
        raise ValueError("incomplete Silver version map")
    if any(not name.isidentifier() for name in versions):
        raise ValueError("invalid Silver table name")
    if (sum(manifest["accepted_counts"].values()) + manifest["rejected_events"]
            != manifest["snapshot_input"]):
        raise ValueError("Silver reconciliation mismatch")
    digest = hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()
    return manifest, digest


def read_pinned(spark, root, manifest, entity):
    if not entity.isidentifier() or entity not in manifest["tables"]:
        raise ValueError("unpublished input")
    return (spark.read.format("delta").option("versionAsOf", manifest["tables"][entity])
            .load(str(root / entity)))


def publish_gold(path, manifest, *, verified):
    """Publish a complete six-product candidate after independent readback.

    Caller supplies verification; single writer, no multi-table transaction.
    """
    if verified is not True or manifest.get("gate") != "PASS":
        raise ValueError("Gold gate blocked")
    if set(manifest.get("products", {})) != PRODUCTS:
        raise ValueError("incomplete Gold product inventory")
    if not manifest.get("run_id") or not manifest.get("silver_manifest_hash"):
        raise ValueError("missing input lineage")
    for item in manifest["products"].values():
        if item.get("gate") != "PASS" or type(item.get("version")) is not int or item["version"] < 0:
            raise ValueError("unverified product")
        if type(item.get("count")) is not int or item["count"] < 0:
            raise ValueError("invalid product count")
    if path.exists():
        previous = json.loads(path.read_text())
        if manifest == previous:
            return False
        if manifest["run_id"] == previous["run_id"]:
            raise ValueError("conflicting Gold publication")
    atomic_json(path, manifest)
    return True

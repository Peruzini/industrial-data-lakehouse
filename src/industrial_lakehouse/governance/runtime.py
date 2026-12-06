"""Governance gate over exact manifest versions and persisted product rows."""
import hashlib
import json
from pathlib import Path

from industrial_lakehouse.governance.catalog import catalog, POLICY_VERSION
from industrial_lakehouse.governance.quality_policy import verify_eligibility
from industrial_lakehouse.operations.state import atomic_json

REGISTRY = Path(__file__).resolve().parents[3] / "contracts/registry-v0.2.json"
PRODUCT_RULES = ("mart_equipment_reliability", "mart_operating_costs",
                 "mart_maintenance_backlog")


def inspect(directory, registry, read_product):
    records = catalog(registry)
    by_layer = {layer: {r["name"] for r in records if r["layer"] == layer}
                for layer in ("source", "bronze", "silver", "gold")}
    source_index = json.loads((directory / "source-index.json").read_text())["batches"]
    silver_path = directory / "silver-data/publication.json"
    gold_path = directory / "gold-data/publication.json"
    silver = json.loads(silver_path.read_text())
    gold = json.loads(gold_path.read_text())
    if silver.get("gate") != "PASS" or gold.get("gate") != "PASS":
        raise ValueError("unpublished data")
    silver_hash = hashlib.sha256(json.dumps(silver, sort_keys=True).encode()).hexdigest()
    if (gold["silver_manifest_hash"] != silver_hash
            or gold["input_bronze_version"] != silver["input_bronze_version"]):
        raise ValueError("publication identity mismatch")
    if sum(silver["accepted_counts"].values()) + silver["rejected_events"] != silver["snapshot_input"]:
        raise ValueError("Silver reconciliation mismatch")
    physical = gold["dimensional_tables"]
    products = gold["products"]
    if set(physical) & set(products):
        raise ValueError("duplicate Gold inventory")
    actual = {"source": {b["entity"] for b in source_index}, "bronze": {"raw"},
              "silver": set(silver["tables"]), "gold": set(physical) | set(products)}
    for layer, names in actual.items():
        if names != by_layer[layer]:
            raise ValueError("governance inventory mismatch: " + layer)
    if any(type(v) is not int or v < 0 for v in silver["tables"].values()):
        raise ValueError("invalid Silver version")
    for name, item in (physical | products).items():
        if type(item["version"]) is not int or item["version"] < 0:
            raise ValueError("invalid Gold version: " + name)
        if type(item["count"]) is not int or item["count"] < 0:
            raise ValueError("invalid Gold count: " + name)
        if name in products and (item["gate"] != "PASS" or
                                 item["evidence"]["gate"] != "PASS"):
            raise ValueError("unverified Gold product")
    evaluated = {}
    for product in PRODUCT_RULES:
        item = products[product]
        rows = read_product(product, item["version"])
        if len(rows) != item["count"]:
            raise ValueError("Gold readback count mismatch")
        violations = sum(len(verify_eligibility(product, row)) for row in rows)
        if violations:
            raise ValueError("unsupported measure policy violation: " + product)
        evaluated[product] = {"rows": len(rows), "violations": violations}
    versions = {"bronze/raw": silver["input_bronze_version"]}
    versions.update({"silver/" + n: v for n, v in silver["tables"].items()})
    versions.update({"gold/" + n: x["version"] for n, x in (physical | products).items()})
    return dict(gate="PASS", policy_version=POLICY_VERSION, run_id=directory.name,
                registered=len(records), inventory={k: len(v) for k, v in actual.items()},
                silver_manifest_hash=silver_hash,
                gold_manifest_hash=hashlib.sha256(gold_path.read_bytes()).hexdigest(),
                records=records, published_versions=versions, eligibility=evaluated)


def run(directory):
    from industrial_lakehouse.spark import create_local_session
    spark = create_local_session(str(directory / "warehouse"))
    try:
        def reader(name, version):
            return [r.asDict() for r in spark.read.format("delta").option(
                "versionAsOf", version).load(str(directory / "gold-data" / name)).collect()]
        result = inspect(directory, json.loads(REGISTRY.read_text()), reader)
    finally:
        spark.stop()
    path = directory / "governance-report.json"
    if path.exists() and json.loads(path.read_text()) != result:
        raise ValueError("immutable governance conflict")
    atomic_json(path, result)
    return {"artifacts": {"governance-report.json": hashlib.sha256(path.read_bytes()).hexdigest()},
            "registered": result["registered"], "gate": result["gate"]}

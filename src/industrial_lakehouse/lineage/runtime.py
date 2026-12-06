"""Actual artifact lineage export; no inferred column-level lineage."""
import hashlib
import json

from industrial_lakehouse.lineage.dependencies import DEPENDENCIES
from industrial_lakehouse.lineage.graph import VersionGraph, pinned_lineage
from industrial_lakehouse.operations.state import atomic_json


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def safe_path(root, relative):
    path = (root / relative).resolve()
    if not path.is_relative_to(root.resolve()) or not path.is_file():
        raise ValueError("unsafe or missing source artifact")
    return path


def run(directory):
    index_path = directory / "source-index.json"
    index = json.loads(index_path.read_text())["batches"]
    batches = {}
    for item in index:
        path = safe_path(directory, item["path"])
        manifest = json.loads(path.read_text())
        if manifest["entity"] != item["entity"] or manifest["batch_id"] in batches:
            raise ValueError("duplicate or mismatched source batch")
        payload = safe_path(path.parent, manifest["records_path"])
        if digest(payload) != manifest["file_sha256"]:
            raise ValueError("source payload hash mismatch")
        batches[manifest["batch_id"]] = digest(path)
    if not batches:
        raise ValueError("empty source lineage")
    silver_path = directory / "silver-data/publication.json"
    gold_path = directory / "gold-data/publication.json"
    silver = json.loads(silver_path.read_text())
    gold = json.loads(gold_path.read_text())
    canonical_hash = hashlib.sha256(json.dumps(silver, sort_keys=True).encode()).hexdigest()
    if gold["silver_manifest_hash"] != canonical_hash:
        raise ValueError("Gold Silver manifest hash mismatch")
    exported = pinned_lineage(batches, silver, gold, DEPENDENCIES)
    graph = VersionGraph()
    for node in exported["nodes"]:
        graph.add(node["layer"], node["name"], node["version"])
    for edge in exported["edges"]:
        graph.connect(edge["source"], edge["target"])
    # Replace contextual placeholder dependencies with actual technical artifacts.
    health = graph.add("gold", "mart_pipeline_health",
                       gold["products"]["mart_pipeline_health"]["version"])
    history = graph.add("silver", "equipment_history", silver["tables"]["equipment_history"])
    graph.edges.remove((history, health))
    silver_manifest = graph.add("metadata", "silver_publication", canonical_hash)
    for node in exported["nodes"]:
        if node["layer"] == "silver":
            graph.connect(node["id"], silver_manifest)
    graph.connect(silver_manifest, health)
    bronze = graph.add("bronze", "raw", silver["input_bronze_version"])
    receipt_paths = sorted((directory / "bronze-receipts").glob("*.json"))
    seen = set()
    for path in receipt_paths:
        receipt = json.loads(path.read_text())
        batch = receipt["batch_id"]
        if batch not in batches or batch in seen or receipt["status"] != "SUCCESS":
            raise ValueError("receipt lineage mismatch")
        seen.add(batch)
        node = graph.add("metadata", "receipt-" + receipt["run_id"], digest(path))
        graph.connect(graph.add("source", batch, batches[batch]), node)
        graph.connect(bronze, node)
        graph.connect(node, health)
    if seen != set(batches):
        raise ValueError("incomplete Bronze receipt lineage")
    result = graph.export()
    result.update(run_id=directory.name, source_batch_count=len(batches),
                  gold_table_count=len(DEPENDENCIES), silver_manifest_hash=canonical_hash,
                  gold_manifest_hash=digest(gold_path),
                  scope="declared_dataset_version_dependencies")
    path = directory / "lineage-report.json"
    if path.exists() and json.loads(path.read_text()) != result:
        raise ValueError("immutable lineage conflict")
    atomic_json(path, result)
    return {"artifacts": {"lineage-report.json": digest(path)}, "nodes": len(result["nodes"]),
            "edges": len(result["edges"]), "gold_tables": len(DEPENDENCIES)}

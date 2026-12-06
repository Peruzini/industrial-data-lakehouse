import hashlib
import json

import pytest

from industrial_lakehouse.lineage.dependencies import DEPENDENCIES
from industrial_lakehouse.lineage.runtime import run


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))


def test_full_manifest_inventory(tmp_path):
    root = tmp_path / "run"
    source = root / "batch"
    source.mkdir(parents=True)
    payload = source / "rows.jsonl"
    payload.write_text("fixture")
    save(source / "manifest.json", dict(entity="equipment", batch_id="B1",
         records_path="rows.jsonl", file_sha256=hashlib.sha256(payload.read_bytes()).hexdigest()))
    save(root / "source-index.json", {"batches": [
        {"entity": "equipment", "path": "batch/manifest.json"}]})
    silver_names = {p.split("/")[1] for inputs in DEPENDENCIES.values()
                    for p in inputs if p.startswith("silver/")} | {"quarantine"}
    silver = dict(gate="PASS", input_bronze_version=23,
                  tables={name: 0 for name in silver_names})
    save(root / "silver-data/publication.json", silver)
    gold = dict(gate="PASS", input_bronze_version=23,
                silver_manifest_hash=hashlib.sha256(json.dumps(silver, sort_keys=True).encode()).hexdigest(),
                dimensional_tables={name: {"version": 0} for name in DEPENDENCIES
                                    if not name.startswith("mart_")},
                products={name: {"version": 0} for name in DEPENDENCIES if name.startswith("mart_")})
    save(root / "gold-data/publication.json", gold)
    save(root / "bronze-receipts/batch-000.json",
         dict(batch_id="B1", run_id="batch-000", status="SUCCESS"))
    first = run(root)
    assert first["gold_tables"] == 25
    assert first == run(root)
    graph = json.loads((root / "lineage-report.json").read_text())
    assert len([n for n in graph["nodes"] if n["layer"] == "gold"]) == 25
    assert any(e["target"] == "silver/quarantine@0" for e in graph["edges"])
    assert any(e["source"].startswith("metadata/receipt-") and
               e["target"] == "gold/mart_pipeline_health@0" for e in graph["edges"])
    payload.write_text("tampered")
    with pytest.raises(ValueError, match="payload hash"):
        run(root)

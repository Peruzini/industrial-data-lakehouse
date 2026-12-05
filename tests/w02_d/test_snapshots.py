import json
from pathlib import Path

from industrial_lakehouse.bronze.envelope import load_batch
from industrial_lakehouse.ingestion.silver_inputs import entity_snapshots
from industrial_lakehouse.simulation.catalog import catalog

REGISTRY = Path(__file__).resolve().parents[2] / "contracts/registry-v0.2.json"


def test_all_entities_and_replay(tmp_path):
    manifests = entity_snapshots(tmp_path, REGISTRY)
    assert len(manifests) == 19
    original = catalog()
    count = 0
    for entity, path in manifests.items():
        manifest, rows = load_batch(path)
        assert manifest["entity"] == entity
        assert [json.loads(row["raw_text"]) for row in rows] == original[entity]
        assert len({row["event_identity"] for row in rows}) == len(rows)
        count += len(rows)
    assert count == sum(map(len, original.values()))
    assert entity_snapshots(tmp_path, REGISTRY) == manifests

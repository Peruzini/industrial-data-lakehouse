"""Bounded dev snapshot exchange for all registered entities."""
import json
from pathlib import Path

from industrial_lakehouse.ingestion.batches import canonical, envelope, write_snapshot
from industrial_lakehouse.simulation.catalog import catalog

STAMP = "2025-02-01T03:00:00Z"


def entity_snapshots(root: Path, registry_path: Path):
    """Canonical fixture path, not proof of individual source transport."""
    registry = json.loads(registry_path.read_text(encoding="utf-8"))
    specs = {c["entity"]: c for c in registry["contracts"]}
    data = catalog()
    if specs.keys() != data.keys():
        raise ValueError("catalog/registry mismatch")
    result = {}
    for entity, spec in sorted(specs.items()):
        source = spec["source"]
        batch_id = f"W02-{source}-{entity}"
        rows = [
            envelope(
                source=source, entity=entity, source_uri=f"fixture/{entity}",
                record_id=canonical([row[k] for k in spec["key"]]),
                raw=canonical(row), fmt="JSON", batch_id=batch_id, stamp=STAMP,
                schema_version="0.2.0",
            )
            for row in data[entity]
        ]
        path = write_snapshot(
            root / entity, rows, source=source, entity=entity, batch_id=batch_id,
            stamp=STAMP, cursor_after="snapshot-1",
        )
        result[entity] = path
    return result

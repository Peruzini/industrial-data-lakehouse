"""Immutable synthetic W02 CDC and negative snapshot fixtures."""
import json
from pathlib import Path

from industrial_lakehouse.ingestion.batches import canonical, envelope, sha, write_snapshot
from industrial_lakehouse.simulation.silver_changes import equipment_events, negative_rows

STAMP = "2025-02-02T03:00:00Z"


def patch_batch(root: Path):
    events = equipment_events()[1:]  # baseline initial image comes from full snapshot
    rows = [envelope(
        source="S02", entity="equipment", source_uri="demo/equipment/patches",
        record_id=e["asset_id"], sequence=str(e["sequence"]), operation=e["operation"],
        raw=canonical(e), fmt="RELATIONAL_JSON", batch_id="W02-CDC", stamp=STAMP,
        schema_version="0.2.0") for e in events]
    payload = "".join(canonical(row) + "\n" for row in rows).encode()
    manifest = {
        "contract_version": "0.2.0", "batch_id": "W02-CDC", "source_system": "S02",
        "entity": "equipment", "extraction_mode": "CHANGES", "window_start": "2025-01-01T03:00:00Z",
        "window_end": STAMP, "as_of": None, "cursor_before": "snapshot-1",
        "cursor_after": "changes-6", "records_path": "records.jsonl",
        "record_count": len(rows), "file_sha256": sha(payload), "created_at": STAMP,
        "profile": "dev", "seed": 20250101,
    }
    root.mkdir(parents=True, exist_ok=True)
    for name, content in (("records.jsonl", payload),
                          ("manifest.json", (canonical(manifest) + "\n").encode())):
        path = root / name
        if path.exists():
            if path.read_bytes() != content:
                raise ValueError("immutable CDC fixture conflict")
        else:
            with path.open("xb") as stream:
                stream.write(content)
    return root / "manifest.json"


def anomaly_batches(root: Path, registry_path: Path):
    specs = {s["entity"]: s for s in json.loads(registry_path.read_text())["contracts"]}
    result = {}
    for entity, row in negative_rows():
        row = dict(row)
        if entity == "cost_transaction":
            row["transaction_id"] = "W02-BAD-COST"
        if entity == "telemetry_reading":
            row["event_id"] = "W02-BAD-TELEMETRY"
        source = specs[entity]["source"]
        batch_id = "W02-ANOMALY-" + entity

        def make(identity, raw, fmt):
            return envelope(source=source, entity=entity, source_uri=f"fixture/anomaly/{entity}",
                            record_id=identity, raw=raw, fmt=fmt, batch_id=batch_id,
                            stamp=STAMP, schema_version="0.2.0")

        rows = [make("bad-" + entity, canonical(row), "JSON")]
        if entity == "telemetry_reading":
            rows.append(make("malformed-telemetry", "intentionally malformed", "RAW_TEXT"))
        result[entity] = write_snapshot(
            root / entity, rows, source=source, entity=entity, batch_id=batch_id,
            stamp=STAMP, cursor_before="snapshot-1", cursor_after="anomaly-1")
    return result

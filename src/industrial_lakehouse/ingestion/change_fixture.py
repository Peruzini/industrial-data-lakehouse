"""Deterministic simulated ordered CDC events; not a database WAL connector."""
from pathlib import Path

from industrial_lakehouse.ingestion.batches import canonical, envelope, sha

STAMP = "2025-02-01T03:00:00Z"
START = "2025-01-01T03:00:00Z"


def changes():
    # Same timestamp updates are ordered by explicit source sequence, not arrival.
    return [
        {"equipment_id": "N01-TRK001", "status": "ACTIVE", "updated_at": START,
         "source_sequence": "1", "operation": "INSERT"},
        {"equipment_id": "N01-TRK001", "status": "INACTIVE", "updated_at": START,
         "source_sequence": "2", "operation": "UPDATE"},
        {"equipment_id": "N01-TRK001", "status": "RETIRED", "updated_at": START,
         "source_sequence": "3", "operation": "DELETE"},
    ]


def change_batch(directory: Path):
    """Simulated change log in arrival order; manifest window is source extraction range."""
    records = [
        envelope(source="S02", entity="equipment", source_uri="demo/equipment/change-log",
                 record_id=row["equipment_id"], sequence=row["source_sequence"],
                 operation=row["operation"], raw=canonical(row), fmt="RELATIONAL_JSON",
                 batch_id="B-CDC-001", stamp=STAMP, schema_version="0.2.0")
        for row in (changes()[0], changes()[2], changes()[1], changes()[1])
    ]
    payload = "".join(canonical(record) + "\n" for record in records).encode("utf-8")
    manifest = {
        "contract_version": "0.2.0", "batch_id": "B-CDC-001", "source_system": "S02",
        "entity": "equipment", "extraction_mode": "CHANGES",
        "window_start": START, "window_end": STAMP, "as_of": None,
        "cursor_before": None, "cursor_after": "3", "records_path": "records.jsonl",
        "record_count": len(records), "file_sha256": sha(payload), "created_at": STAMP,
        "profile": "dev", "seed": 20250101,
    }
    directory.mkdir(parents=True, exist_ok=True)
    for path, content in (
        (directory / "records.jsonl", payload),
        (directory / "manifest.json", (canonical(manifest) + "\n").encode("utf-8")),
    ):
        if path.exists():
            if path.read_bytes() != content:
                raise ValueError("immutable batch conflict")
        else:
            with path.open("xb") as stream:
                stream.write(content)
    return directory / "manifest.json"

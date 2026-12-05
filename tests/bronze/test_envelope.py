import json

import pytest

from industrial_lakehouse.bronze.envelope import BatchError, digest, event_identity, load_batch

STAMP = "2025-01-01T03:00:00Z"


def record(raw="malformed payload kept verbatim"):
    r = {
        "source_system": "S04", "entity": "telemetry", "source_uri": "fixture/telemetry.jsonl",
        "source_record_id": "E1", "source_sequence": None, "operation": "SNAPSHOT",
        "schema_version": "0.1.0", "payload_format": "RAW_TEXT", "raw_text": raw,
        "source_record_hash": digest(raw.encode()), "batch_id": "B1", "ingested_at": STAMP,
    }
    r["event_identity"] = event_identity(r)
    return r


def batch(tmp_path, rows, **overrides):
    content = "".join(json.dumps(r) + "\n" for r in rows).encode()
    (tmp_path / "records.jsonl").write_bytes(content)
    m = {
        "contract_version": "0.2.0", "batch_id": "B1", "source_system": "S04",
        "entity": "telemetry", "extraction_mode": "SNAPSHOT", "window_start": None,
        "window_end": None, "as_of": STAMP, "cursor_before": None, "cursor_after": "c1",
        "records_path": "records.jsonl", "record_count": len(rows),
        "file_sha256": digest(content), "created_at": STAMP, "profile": "dev", "seed": 20250101,
    }
    m.update(overrides)
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(m), encoding="utf-8")
    return path


def test_raw_payload_and_replay_preserved(tmp_path):
    r = record()
    _, rows = load_batch(batch(tmp_path, [r, r]))
    assert rows == [r, r]


@pytest.mark.parametrize("overrides", [
    {"record_count": 3}, {"file_sha256": "bad"}, {"records_path": "../records.jsonl"},
    {"contract_version": "9"}, {"source_system": "S01"}, {"created_at": "2025-01-01"},
])
def test_invalid_manifest(tmp_path, overrides):
    with pytest.raises(BatchError):
        load_batch(batch(tmp_path, [record()], **overrides))


def test_conflicting_identity(tmp_path):
    with pytest.raises(BatchError, match="conflicting event"):
        load_batch(batch(tmp_path, [record("one"), record("two")]))


def test_payload_tamper(tmp_path):
    r = record()
    r["raw_text"] = "changed without hash"
    with pytest.raises(BatchError, match="payload hash"):
        load_batch(batch(tmp_path, [r]))

"""Canonical C2 envelope and immutable single-source snapshot exchange."""
import csv
import hashlib
import json
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha(data):
    return hashlib.sha256(data).hexdigest()


def envelope(*, source, entity, source_uri, record_id, raw, fmt, batch_id,
             stamp, sequence=None, operation="SNAPSHOT", schema_version="0.1.0"):
    identity = canonical([source, entity, record_id, sequence, operation])
    return {
        "source_system": source, "entity": entity, "source_uri": source_uri,
        "source_record_id": record_id, "source_sequence": sequence,
        "operation": operation, "schema_version": schema_version, "payload_format": fmt,
        "raw_text": raw, "source_record_hash": sha(raw.encode("utf-8")),
        "event_identity": sha(identity.encode("utf-8")), "batch_id": batch_id,
        "ingested_at": stamp,
    }


def write_snapshot(directory: Path, records, *, source, entity, batch_id, stamp,
                   cursor_before=None, cursor_after=None, seed=20250101):
    """Create immutable payload and manifest; reject differing retry content."""
    directory.mkdir(parents=True, exist_ok=True)
    rows = list(records)
    if any((r["source_system"], r["entity"], r["batch_id"]) != (source, entity, batch_id)
           for r in rows):
        raise ValueError("mixed batch")
    payload = "".join(canonical(r) + "\n" for r in rows).encode("utf-8")
    manifest = {
        "contract_version": "0.2.0", "batch_id": batch_id, "source_system": source,
        "entity": entity, "extraction_mode": "SNAPSHOT", "window_start": None,
        "window_end": None, "as_of": stamp, "cursor_before": cursor_before,
        "cursor_after": cursor_after, "records_path": "records.jsonl",
        "record_count": len(rows), "file_sha256": sha(payload), "created_at": stamp,
        "profile": "dev", "seed": seed,
    }
    for path, data in (
        (directory / "records.jsonl", payload),
        (directory / "manifest.json", (canonical(manifest) + "\n").encode("utf-8")),
    ):
        if path.exists():
            if path.read_bytes() != data:
                raise ValueError("immutable batch conflict")
        else:
            with path.open("xb") as stream:
                stream.write(data)
    return directory / "manifest.json"


def csv_records(path: Path, key: str, **context):
    # Preserve parsed values and field names losslessly in canonical JSON;
    # source file digest remains available separately in the source manifest.
    with path.open(encoding="utf-8", newline="") as stream:
        for index, row in enumerate(csv.DictReader(stream), 1):
            yield envelope(record_id=row.get(key) or f"invalid-{index}",
                           raw=canonical(row), fmt="JSON", **context)


def jsonl_records(path: Path, key: str, **context):
    with path.open(encoding="utf-8", newline="") as stream:
        for index, line in enumerate(stream, 1):
            raw = line.rstrip("\r\n")
            try:
                row = json.loads(raw)
                record_id = row[key]
                if not isinstance(record_id, str) or not record_id:
                    raise ValueError
                fmt = "JSON"
            except (ValueError, KeyError, TypeError):
                record_id, fmt = f"invalid-{index}", "RAW_TEXT"
            yield envelope(record_id=record_id, raw=raw, fmt=fmt, **context)


def postgres_records(connection, key: str, **context):
    # Fixed query against the demo source, no user-controlled SQL identifiers.
    with connection.cursor() as cursor:
        cursor.execute("SELECT record FROM demo_maintenance ORDER BY record_id")
        for (row,) in cursor:
            if isinstance(row, str):
                row = json.loads(row)
            yield envelope(record_id=row[key], raw=canonical(row),
                           fmt="RELATIONAL_JSON", **context)


def rest_records(base_url: str, key: str, *, page_size=50, max_pages=100, **context):
    """Bounded local pagination; fail closed on repeated or non-monotonic cursors."""
    cursor = 0
    seen = set()
    for _ in range(max_pages):
        query = urlencode({"cursor": cursor, "limit": page_size})
        with urlopen(base_url + "?" + query, timeout=5) as response:
            page = json.load(response)
        for row in page["records"]:
            record_id = row[key]
            if record_id in seen:
                raise ValueError("duplicate REST identity")
            seen.add(record_id)
            yield envelope(record_id=record_id, raw=canonical(row), fmt="JSON", **context)
        next_cursor = page["next_cursor"]
        if next_cursor is None:
            return
        if type(next_cursor) is not int or next_cursor <= cursor:
            raise ValueError("non-monotonic REST cursor")
        cursor = next_cursor
    raise ValueError("REST page limit exceeded")

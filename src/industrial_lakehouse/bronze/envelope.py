"""C2 manifest and raw envelope validation, independent of source schemas."""
import hashlib
import json
from datetime import datetime, timedelta
from pathlib import Path


class BatchError(ValueError):
    """Malformed or conflicting batch."""


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def event_identity(record: dict) -> str:
    parts = [record[key] for key in (
        "source_system", "entity", "source_record_id", "source_sequence", "operation"
    )]
    return digest(json.dumps(parts, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))


def require_utc(value: str) -> None:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.utcoffset() != timedelta(0):
            raise ValueError
    except (AttributeError, TypeError, ValueError) as exc:
        raise BatchError("timestamp must be UTC") from exc


def nonempty(obj: dict, key: str) -> None:
    if not isinstance(obj.get(key), str) or not obj[key].strip():
        raise BatchError(f"missing or invalid {key}")


def validate_record(record: dict, manifest: dict) -> None:
    if not isinstance(record, dict):
        raise BatchError("record must be an object")
    for key in (
        "source_system", "entity", "source_uri", "source_record_id",
        "operation", "schema_version", "payload_format", "source_record_hash",
        "batch_id", "ingested_at", "event_identity",
    ):
        nonempty(record, key)
    if record["source_system"] not in {"S01", "S02", "S03", "S04"}:
        raise BatchError("invalid source")
    for key in ("source_system", "entity", "batch_id"):
        if record[key] != manifest[key]:
            raise BatchError(f"manifest mismatch: {key}")
    if "source_sequence" not in record or (
        record["source_sequence"] is not None and not isinstance(record["source_sequence"], str)
    ):
        raise BatchError("invalid source_sequence")
    if record["operation"] not in {"SNAPSHOT", "INSERT", "UPDATE", "DELETE"}:
        raise BatchError("invalid operation")
    if record["payload_format"] not in {"CSV_RECORD", "JSON", "RELATIONAL_JSON", "RAW_TEXT"}:
        raise BatchError("invalid payload format")
    if not isinstance(record.get("raw_text"), str):
        raise BatchError("missing raw text")
    if digest(record["raw_text"].encode("utf-8")) != record["source_record_hash"]:
        raise BatchError("payload hash mismatch")
    if event_identity(record) != record["event_identity"]:
        raise BatchError("event identity mismatch")
    require_utc(record["ingested_at"])


def load_batch(manifest_path: Path) -> tuple[dict, list[dict]]:
    """Validate entire bounded dev batch before persistence; no cursor side effects."""
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if not isinstance(manifest, dict):
            raise BatchError("manifest must be an object")
        for key in (
            "contract_version", "batch_id", "source_system", "entity", "extraction_mode",
            "records_path", "file_sha256", "created_at", "profile",
        ):
            nonempty(manifest, key)
        if manifest["contract_version"] != "0.2.0":
            raise BatchError("unsupported contract version")
        if manifest["source_system"] not in {"S01", "S02", "S03", "S04"}:
            raise BatchError("invalid source")
        if not all(k in manifest for k in (
            "window_start", "window_end", "as_of", "cursor_before", "cursor_after", "seed"
        )):
            raise BatchError("incomplete manifest")
        if type(manifest["seed"]) is not int:
            raise BatchError("invalid seed")
        if manifest["extraction_mode"] == "CHANGES":
            require_utc(manifest["window_start"])
            require_utc(manifest["window_end"])
            start = datetime.fromisoformat(manifest["window_start"].replace("Z", "+00:00"))
            end = datetime.fromisoformat(manifest["window_end"].replace("Z", "+00:00"))
            if start >= end or manifest["as_of"] is not None:
                raise BatchError("invalid change window")
        elif manifest["extraction_mode"] == "SNAPSHOT":
            require_utc(manifest["as_of"])
            if manifest["window_start"] is not None or manifest["window_end"] is not None:
                raise BatchError("snapshot must not declare a change window")
        else:
            raise BatchError("invalid extraction mode")
        require_utc(manifest["created_at"])
        count = manifest.get("record_count")
        if type(count) is not int or count < 0:
            raise BatchError("invalid record count")
        rel = Path(manifest["records_path"])
        root = manifest_path.resolve().parent
        path = (root / rel).resolve()
        if rel.is_absolute() or ".." in rel.parts or not path.is_relative_to(root):
            raise BatchError("unsafe records path")
        content = path.read_bytes()
        if digest(content) != manifest["file_sha256"]:
            raise BatchError("batch file hash mismatch")
        records = [json.loads(line) for line in content.decode("utf-8").splitlines()]
        if len(records) != count:
            raise BatchError("batch count mismatch")
        seen = {}
        for record in records:
            validate_record(record, manifest)
            identity = record["event_identity"]
            payload_hash = record["source_record_hash"]
            if identity in seen and seen[identity] != payload_hash:
                raise BatchError("conflicting event identity within batch")
            seen[identity] = payload_hash
        return manifest, records
    except (OSError, UnicodeError, KeyError, TypeError, json.JSONDecodeError) as exc:
        raise BatchError("unreadable batch or invalid structure") from exc

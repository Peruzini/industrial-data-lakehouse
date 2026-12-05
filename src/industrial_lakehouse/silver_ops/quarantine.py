"""Durable local quarantine reference, keyed by event and rule version."""
import hashlib
import json
from pathlib import Path

from industrial_lakehouse.operations.state import atomic_json


def quarantine_key(event_identity, rule_id, rule_version):
    return hashlib.sha256(json.dumps(
        [event_identity, rule_id, rule_version], separators=(",", ":"),
        ensure_ascii=False,
    ).encode()).hexdigest()


class Quarantine:
    def __init__(self, root: Path):
        self.root = root

    def record(self, *, event_identity, rule_id, rule_version, source, entity,
               batch_id, record_hash, bronze_locator, observed_at):
        fields = dict(event_identity=event_identity, rule_id=rule_id,
                      rule_version=rule_version, source=source, entity=entity,
                      batch_id=batch_id, record_hash=record_hash,
                      bronze_locator=bronze_locator)
        if not all(isinstance(v, str) and v for v in fields.values()):
            raise ValueError("missing quarantine provenance")
        key = quarantine_key(event_identity, rule_id, rule_version)
        path = self.root / f"{key}.json"
        if path.exists():
            previous = json.loads(path.read_text(encoding="utf-8"))
            if any(previous[k] != v for k, v in fields.items()):
                raise ValueError("conflicting quarantine provenance")
            return key
        atomic_json(path, dict(fields, quarantine_id=key, status="OPEN",
                              observed_at=observed_at, resolution=None))
        return key

    def resolve(self, key, *, reprocess_run_id, corrected_event_identity, resolved_at):
        if len(key) != 64 or any(c not in "0123456789abcdef" for c in key):
            raise ValueError("invalid quarantine key")
        if not reprocess_run_id or not corrected_event_identity:
            raise ValueError("resolution lineage required")
        path = self.root / f"{key}.json"
        previous = json.loads(path.read_text(encoding="utf-8"))
        resolution = dict(reprocess_run_id=reprocess_run_id,
                          corrected_event_identity=corrected_event_identity,
                          resolved_at=resolved_at)
        if previous["status"] == "RESOLVED":
            if previous["resolution"] != resolution:
                raise ValueError("conflicting resolution")
            return False
        atomic_json(path, dict(previous, status="RESOLVED", resolution=resolution))
        return True

"""Single-writer local publication manifest; no multi-table transaction."""
import json
from pathlib import Path

from industrial_lakehouse.operations.state import atomic_json


def publish(path: Path, manifest, *, verified: bool):
    """Only expose immutable verified table versions after explicit gate success."""
    if not verified or manifest.get("gate") != "PASS":
        raise ValueError("publication blocked")
    version = manifest.get("input_bronze_version")
    if not manifest.get("run_id") or type(version) is not int or version < 0:
        raise ValueError("invalid input version")
    tables = manifest.get("tables")
    if not isinstance(tables, dict) or not tables:
        raise ValueError("missing table versions")
    if any(type(v) is not int or v < 0 for v in tables.values()):
        raise ValueError("invalid table version")
    if path.exists():
        current = json.loads(path.read_text(encoding="utf-8"))
        if current == manifest:
            return False
        if current["run_id"] == manifest["run_id"]:
            raise ValueError("conflicting publication")
        if current["input_bronze_version"] >= manifest["input_bronze_version"]:
            raise ValueError("stale input checkpoint")
    atomic_json(path, manifest)
    return True

from datetime import date, datetime, time, timedelta
from decimal import Decimal
import json
import math
from pathlib import Path

from industrial_lakehouse.simulation.catalog import catalog
from industrial_lakehouse.simulation.dev_profile import logical_digest


def valid(value, type_name):
    if type_name.startswith("enum:"):
        return value in type_name[5:].split("|")
    if type_name.startswith("decimal"):
        return isinstance(value, str) and Decimal(value).is_finite()
    if type_name == "timestamp_utc":
        return datetime.fromisoformat(value).utcoffset() == timedelta(0)
    if type_name == "date":
        return bool(date.fromisoformat(value))
    if type_name == "time":
        return bool(time.fromisoformat(value))
    if type_name == "double":
        return type(value) in (int, float) and math.isfinite(value)
    if type_name == "integer":
        return type(value) is int
    if type_name == "boolean":
        return type(value) is bool
    return isinstance(value, str)


def test_reconciled_catalog_complete_and_deterministic():
    root = Path(__file__).resolve().parents[2]
    registry = json.loads((root / "contracts/registry-v0.2.json").read_text())
    first, second = catalog(), catalog()
    specs = {c["entity"]: c for c in registry["contracts"]}
    assert len(specs) == 19 and specs.keys() == first.keys() == second.keys()
    for name, rows in first.items():
        assert rows and logical_digest(rows) == logical_digest(second[name])
        spec = specs[name]
        keys = [tuple(row[k] for k in spec["key"]) for row in rows]
        assert len(keys) == len(set(keys)), name
        for row in rows:
            for field in spec["fields"]:
                assert field["name"] in row, (name, field["name"])
                value = row[field["name"]]
                assert field["nullable"] if value is None else valid(value, field["type"]), field
    assets = {r["equipment_id"] for r in first["equipment"]}
    for name, rows in first.items():
        assert all(r.get("equipment_id") in assets or r.get("equipment_id") is None
                   for r in rows), name
    assert len(first["telemetry_reading"]) == 14400
    assert len(first["failure_event"]) == 60
    assert len(first["operating_budget"]) == 1

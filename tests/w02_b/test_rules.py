import json
from pathlib import Path

from industrial_lakehouse.silver_quality.rules import (
    reference_index, type_valid, validate_references, validate_snapshot,
)
from industrial_lakehouse.simulation.catalog import catalog

REGISTRY = Path(__file__).resolve().parents[2] / "contracts/registry-v0.2.json"


def test_full_dev_catalog_schema_and_fk():
    specs = {c["entity"]: c for c in json.loads(REGISTRY.read_text())["contracts"]}
    rows = catalog()
    index = reference_index(rows)
    for entity, records in rows.items():
        for row in records:
            assert validate_snapshot(row, specs[entity]) == [], (entity, row)
            assert validate_references(entity, row, index) == [], (entity, row)


def test_precision_strict_types_and_unknown_fields():
    assert type_valid("999.99", "decimal(5,2)")
    assert not type_valid("1000.00", "decimal(5,2)")
    assert not type_valid("1.001", "decimal(5,2)")
    assert not type_valid(1.0, "decimal(5,2)")
    assert not type_valid(True, "integer")
    assert not type_valid(float("nan"), "double")
    assert not type_valid("2025-01-01", "timestamp_utc")
    spec = {"key": ["id"], "fields": [{"name": "id", "type": "string", "nullable": False}]}
    assert validate_snapshot({"id": None, "extra": 1}, spec) == [
        "DQ_NULL:id", "DQ_UNKNOWN:extra"
    ]


def test_compound_reference():
    rows = catalog()
    row = dict(rows["cost_transaction"][0], site_id="WRONG")
    reasons = validate_references("cost_transaction", row, reference_index(rows))
    assert "DQ_FK:site_id,cost_center_id->cost_center" in reasons

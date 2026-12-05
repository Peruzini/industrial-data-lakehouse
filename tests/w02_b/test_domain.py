import json
from pathlib import Path

from industrial_lakehouse.silver_quality.catalog_gate import classify_catalog
from industrial_lakehouse.silver_quality.domain import validate_domain
from industrial_lakehouse.simulation.catalog import catalog

REGISTRY = Path(__file__).resolve().parents[2] / "contracts/registry-v0.2.json"


def specs():
    return {c["entity"]: c for c in json.loads(REGISTRY.read_text())["contracts"]}


def test_complete_catalog_quality():
    data = catalog()
    accepted, rejected = classify_catalog(data, specs())
    assert not rejected, rejected
    assert sum(map(len, accepted.values())) == sum(map(len, data.values()))


def test_dependency_rejection_propagates():
    data = catalog()
    data["site"][0]["name"] = None
    accepted, rejected = classify_catalog(data, specs())
    assert not accepted["equipment"]
    assert not accepted["telemetry_reading"]
    assert ("telemetry_reading", 0) in rejected


def test_duplicate_and_domain_rejections():
    data = catalog()
    rows = data["production_shift"]
    rows[0]["produced_tons"] = "-1.000"
    data["production_shift"].append(dict(rows[1]))
    accepted, rejected = classify_catalog(data, specs())
    assert rejected[("production_shift", 0)] == ["DQ_NEGATIVE:produced_tons"]
    assert rejected[("production_shift", 1)] == ["DQ_DUPLICATE_KEY"]
    assert rejected[("production_shift", len(rows) - 1)] == ["DQ_DUPLICATE_KEY"]
    assert len(accepted["production_shift"]) == 178
    shift = dict(data["equipment_shift"][0], operating_minutes=481)
    assert "DQ_SHIFT_BALANCE" in validate_domain("equipment_shift", shift)

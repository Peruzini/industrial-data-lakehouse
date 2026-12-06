import json
from pathlib import Path

import pytest

from industrial_lakehouse.governance.catalog import catalog, coverage
from industrial_lakehouse.governance.quality_policy import verify_eligibility


def test_registry_policy_coverage():
    registry = json.loads((Path(__file__).resolve().parents[2] /
                           "contracts/registry-v0.2.json").read_text())
    records = catalog(registry)
    assert len(records) == 66
    assert len({(r["layer"], r["name"]) for r in records}) == 66
    gold = [r["name"] for r in records if r["layer"] == "gold"]
    assert coverage(records, gold, "gold") == {"gate": "PASS", "registered": 25}
    quarantine = next(r for r in records if r["name"] == "quarantine")
    assert quarantine["classification"] == "RESTRICTED_SYNTHETIC"
    assert not quarantine["retention_enforced"] and not quarantine["access_enforced"]
    with pytest.raises(ValueError, match="unregistered"):
        coverage(records, gold + ["unknown"], "gold")


def test_unsupported_measure_policy():
    row = dict(coverage_complete=False, availability=None, utilization=None,
               mtbf_hours=None, mttr_hours=None)
    assert verify_eligibility("mart_equipment_reliability", row) == []
    assert verify_eligibility("mart_equipment_reliability", dict(row, availability=0)) == [
        "INCOMPLETE_EXPOSURE:availability"]
    assert verify_eligibility("mart_operating_costs", {"cost_per_ton": 5}) == [
        "UNSUPPORTED_COST_ALLOCATION"]

import hashlib
import json
from pathlib import Path

import pytest

from industrial_lakehouse.governance.catalog import catalog
from industrial_lakehouse.governance.runtime import inspect

REGISTRY = Path(__file__).resolve().parents[2] / "contracts/registry-v0.2.json"


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))


def test_actual_version_contract_and_policy(tmp_path):
    registry = json.loads(REGISTRY.read_text())
    records = catalog(registry)
    names = {layer: [r["name"] for r in records if r["layer"] == layer]
             for layer in ("source", "silver", "gold")}
    save(tmp_path / "source-index.json",
         {"batches": [{"entity": e} for e in names["source"]]})
    silver = dict(gate="PASS", input_bronze_version=23,
                  tables={e: 0 for e in names["silver"]}, accepted_counts={"all": 18419},
                  rejected_events=157, snapshot_input=18576)
    save(tmp_path / "silver-data/publication.json", silver)
    products = {n: dict(version=0, count=1, gate="PASS", evidence={"gate": "PASS"})
                for n in names["gold"] if n.startswith("mart_")}
    gold = dict(gate="PASS", input_bronze_version=23,
                silver_manifest_hash=hashlib.sha256(json.dumps(silver, sort_keys=True).encode()).hexdigest(),
                products=products,
                dimensional_tables={n: dict(version=0, count=1) for n in names["gold"]
                                    if not n.startswith("mart_")})
    save(tmp_path / "gold-data/publication.json", gold)
    rows = {
        "mart_equipment_reliability": dict(coverage_complete=False, availability=None,
                                           utilization=None, mtbf_hours=None, mttr_hours=None),
        "mart_operating_costs": {"cost_per_ton": None},
        "mart_maintenance_backlog": {"is_open": True, "remaining_labor_hours": None},
    }

    def reader(name, version):
        assert version == 0
        return [rows[name]]

    report = inspect(tmp_path, registry, reader)
    assert report["registered"] == 66
    assert report["inventory"] == {"source": 19, "bronze": 1, "silver": 21, "gold": 25}
    assert len(report["published_versions"]) == 47
    rows["mart_operating_costs"]["cost_per_ton"] = 10
    with pytest.raises(ValueError, match="policy violation"):
        inspect(tmp_path, registry, reader)
    gold["products"].pop("mart_operating_costs")
    save(tmp_path / "gold-data/publication.json", gold)
    with pytest.raises(ValueError, match="inventory mismatch"):
        inspect(tmp_path, registry, reader)

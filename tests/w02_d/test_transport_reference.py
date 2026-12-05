from pathlib import Path
import json

from industrial_lakehouse.ingestion.source_transport import csv_roundtrip
from industrial_lakehouse.simulation.catalog import catalog
from industrial_lakehouse.simulation.silver_changes import equipment_events, negative_rows

REGISTRY = Path(__file__).resolve().parents[2] / "contracts/registry-v0.2.json"


def test_explicit_csv_null_and_types(tmp_path):
    specs = {c["entity"]: c for c in json.loads(REGISTRY.read_text())["contracts"]}
    data = catalog()
    for entity in ("cost_transaction", "production_target", "operating_budget"):
        assert list(csv_roundtrip(tmp_path / f"{entity}.csv", data[entity],
                                  specs[entity])) == data[entity]


def test_incremental_and_negative_fixture():
    events = equipment_events()
    assert events[0]["operation"] == "INSERT"
    assert events[2]["effective_at"] < events[1]["effective_at"]
    assert events[4]["operation"] == "DELETE"
    assert events[-1] == events[1]
    assert len(negative_rows()) == 4

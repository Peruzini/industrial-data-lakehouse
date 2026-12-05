import json
from pathlib import Path

from industrial_lakehouse.ingestion.change_fixture import change_batch


def test_ordered_change_identity_and_replay(tmp_path):
    path = change_batch(tmp_path)
    rows = [json.loads(line) for line in (tmp_path / "records.jsonl").read_text().splitlines()]
    assert [r["source_sequence"] for r in rows] == ["1", "3", "2", "2"]
    assert len({r["event_identity"] for r in rows}) == 3
    assert rows[1]["operation"] == "DELETE"
    assert change_batch(tmp_path) == path
    manifest = json.loads(path.read_text())
    assert manifest["extraction_mode"] == "CHANGES" and manifest["cursor_after"] == "3"


def test_proposed_registry_structure():
    root = Path(__file__).resolve().parents[2]
    registry = json.loads((root / "contracts/proposed/v0.2/registry.json").read_text())
    assert len(registry["contracts"]) == 12
    for contract in registry["contracts"]:
        names = {field["name"] for field in contract["fields"]}
        assert set(contract["key"]) <= names
        assert len(names) == len(contract["fields"])
        assert all(not f["nullable"] for f in contract["fields"] if f["name"] in contract["key"])

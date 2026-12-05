"""Structural checks; record-level validation belongs to the sources wave."""
import json
from pathlib import Path

import pytest


CONTRACT_ROOT = Path(__file__).resolve().parents[2] / "contracts"
FILES = sorted(CONTRACT_ROOT.glob("*/*.json"))
EXPECTED = {f"DC-{i:02d}" for i in range(1, 8)}


def test_contract_inventory():
    contracts = [json.loads(path.read_text(encoding="utf-8")) for path in FILES]
    assert len(contracts) == 7
    assert {contract["id"] for contract in contracts} == EXPECTED


@pytest.mark.parametrize("path", FILES, ids=lambda path: path.stem)
def test_contract_structure(path):
    contract = json.loads(path.read_text(encoding="utf-8"))
    assert contract["version"] == "0.1.0"
    assert contract["status"] == "draft"
    assert contract["grain"] and contract["source"] and contract["rules"]
    names = [field["name"] for field in contract["fields"]]
    assert len(names) == len(set(names))
    assert contract["key"]
    assert set(contract["key"]) <= set(names)
    for field in contract["fields"]:
        assert field["type"] and isinstance(field["nullable"], bool)
        if field["name"] in contract["key"]:
            assert not field["nullable"]

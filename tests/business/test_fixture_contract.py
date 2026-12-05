"""Independent fixture results; no production Gold implementation."""
from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path

from oracle import downtime_minutes, ratio, selected_target, signed_cost

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures/business/w01-reconciliation.json"


def test_external_fixture_arithmetic():
    cases = {c["id"]: c for c in json.loads(FIXTURE.read_text())["cases"]}
    c = cases["weighted_availability"]
    scheduled = sum(r["scheduled"] for r in c["input"])
    available = sum(r["scheduled"] - r["down"] for r in c["input"])
    assert scheduled == c["expected"]["scheduled"]
    assert available == c["expected"]["available"]
    assert ratio(Decimal(available), Decimal(scheduled)) == Decimal(c["expected"]["ratio"])
    c = cases["target_as_of"]
    key = ("N01", "EXTRACTION", "shift1", "DRY")
    rows = [dict(r, key=key, approved_at=datetime.fromisoformat(r["approved_at"]))
            for r in c["input"]]
    for hour, result in [(3, "early"), (6, "late")]:
        cutoff = datetime.fromisoformat(f"2025-01-01T0{hour}:00:00Z")
        assert selected_target(rows, key, cutoff) == Decimal(c["expected"][result])
    c = cases["cost_reversal"]
    assert signed_cost(c["input"], "BRL") == Decimal(c["expected"]["net"])
    c = cases["zero_denominator"]
    assert ratio(Decimal(c["input"]["numerator"]), Decimal(c["input"]["denominator"])) is None
    c = cases["downtime_overlap"]
    intervals = [tuple(map(datetime.fromisoformat, pair)) for pair in c["input"]["intervals"]]
    windows = [tuple(map(datetime.fromisoformat, pair)) for pair in c["input"]["windows"]]
    assert [downtime_minutes(intervals, *w) for w in windows] == c["expected"]

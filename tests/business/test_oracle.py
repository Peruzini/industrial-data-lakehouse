from datetime import datetime
from decimal import Decimal

import pytest

from oracle import downtime_minutes, matched_variance, ratio, selected_target, signed_cost


def dt(h, m=0):
    return datetime(2025, 1, 1, h, m)


def test_overlap_and_shift_split():
    intervals = [(dt(6), dt(9)), (dt(7), dt(10))]
    assert downtime_minutes(intervals, dt(0), dt(8)) == 120
    assert downtime_minutes(intervals, dt(8), dt(16)) == 120


def test_weighted_ratio_and_null():
    assert ratio(Decimal(50 + 90), Decimal(100 + 1000)) == Decimal(140) / Decimal(1100)
    assert ratio(Decimal(1), Decimal(0)) is None


def test_revision_as_of_cutoff():
    key = ("N01", "EXTRACTION", "shift-1", "DRY")
    rows = [
        {"key": key, "version": 1, "approved_at": dt(1), "tons": "100"},
        {"key": key, "version": 2, "approved_at": dt(5), "tons": "120"},
    ]
    assert selected_target(rows, key, dt(3)) == 100
    assert selected_target(rows, key, dt(6)) == 120
    assert selected_target(rows, key, dt(0)) is None


def test_signed_cost_and_duplicate():
    rows = [
        {"id": "P1", "amount": "100.25", "currency": "BRL"},
        {"id": "P2", "amount": "-25.25", "currency": "BRL"},
    ]
    assert signed_cost(rows, "BRL") == Decimal("75.00")
    with pytest.raises(ValueError, match="duplicate"):
        signed_cost(rows + [rows[0]], "BRL")
    with pytest.raises(ValueError, match="currency"):
        signed_cost(rows, "USD")


def test_incompatible_measurement_basis():
    a = {"key": ("N01", "EXTRACTION", "shift-1", "DRY"), "tons": "120"}
    b = {"key": ("N01", "EXTRACTION", "shift-1", "WET"), "tons": "100"}
    with pytest.raises(ValueError, match="incompatible"):
        matched_variance(a, b)
    assert matched_variance(a, {"key": a["key"], "tons": "100"}) == 20

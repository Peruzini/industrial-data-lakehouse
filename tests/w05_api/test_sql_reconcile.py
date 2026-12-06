import json
import pytest

from industrial_lakehouse.platforms.api_sql_reconcile import reconcile_decimal


@pytest.mark.parametrize("aux", [{}, {"type_precision": 12, "type_scale": 2}])
def test_documented_full_type(aux):
    report, ok = reconcile_decimal({"type_text": "DECIMAL(12, 2)",
        "type_json": json.dumps({"type": "decimal(12,2)"}), **aux})
    assert ok and report["type_text_decimal"] == [12, 2]


@pytest.mark.parametrize("column", [
    {"type_text": "decimal(10,2)"},
    {"type_text": "decimal(12,2)", "type_precision": 10},
    {"type_text": "decimal(12,2)", "type_json": '"decimal(12,3)"'},
    {"type_precision": 12, "type_scale": 2},
])
def test_conflict(column):
    assert not reconcile_decimal(column)[1]

import pytest

from industrial_lakehouse.platforms.fabric import plan


def test_schema_namespace_and_fail_closed():
    keys = ["bronze/raw", "silver/equipment", "gold/dim_equipment"]
    kwargs = dict(trial_active=True, schema_enabled=True)
    result = plan("industrial_lakehouse", "industrial_dev", keys, "q04", **kwargs)
    assert result["tables"]["gold/dim_equipment"] == "`industrial_dev`.`q04_gold_dim_equipment`"
    assert result["status"] == "PLANNED_NOT_EXECUTED"
    assert result["staging"].startswith("Files/")
    for changes in ({"trial_active": False}, {"schema_enabled": False}):
        with pytest.raises(ValueError):
            plan("industrial_lakehouse", "industrial_dev", keys, "q04", **(kwargs | changes))
    with pytest.raises(ValueError, match="duplicate"):
        plan("industrial_lakehouse", "industrial_dev", keys + keys, "q04", **kwargs)
    with pytest.raises(ValueError):
        plan("industrial_lakehouse", "dbo", keys, "q04", **kwargs)

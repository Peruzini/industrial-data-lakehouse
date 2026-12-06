"""Fabric namespace planning, not a tenant or capacity provisioner."""
from industrial_lakehouse.platforms.naming import identifier, qualified, snapshot_table


def fabric_target(lakehouse, schema, layer, dataset, run_key):
    """Use a schema-enabled default Lakehouse, never DBFS or UC volume paths."""
    identifier(lakehouse)
    if not schema.startswith("industrial_dev"):
        raise ValueError("dedicated industrial_dev schema required")
    return (identifier(schema), snapshot_table(layer, dataset, run_key))


def plan(lakehouse, schema, dataset_keys, run_key, *, trial_active, schema_enabled):
    if not trial_active:
        raise ValueError("Fabric trial or other approved free capacity required")
    if not schema_enabled:
        raise ValueError("schema-enabled default Lakehouse required")
    names = {}
    for key in dataset_keys:
        layer, dataset = key.split("/")
        target = qualified(*fabric_target(lakehouse, schema, layer, dataset, run_key))
        if key in names or target in names.values():
            raise ValueError("duplicate target")
        names[key] = target
    return {"lakehouse": lakehouse, "schema": schema, "staging": "Files/industrial_w05/",
            "tables": names, "status": "PLANNED_NOT_EXECUTED"}

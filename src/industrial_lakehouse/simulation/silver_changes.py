"""Deterministic W02 explicit patches and negative quality fixtures."""
from industrial_lakehouse.simulation.catalog import catalog


def equipment_events():
    row = catalog()["equipment"][0]
    asset = row["equipment_id"]
    initial = {key: row[key] for key in ("site_id", "criticality", "status")}

    def event(day, sequence, op, values):
        return dict(asset_id=asset, effective_at=f"2025-01-{day:02}T03:00:00Z",
                    sequence=sequence, operation=op, values=values)

    insert = event(1, 1, "INSERT", initial)
    later = event(10, 2, "UPDATE", {"status": "INACTIVE"})
    late = event(5, 3, "UPDATE", {"criticality": "LOW"})
    same = event(10, 4, "UPDATE", {"status": "ACTIVE"})
    delete = event(20, 5, "DELETE", {})
    reinsert = event(25, 6, "INSERT", initial)
    return [insert, later, late, same, delete, reinsert, later]


def negative_rows():
    data = catalog()
    return [
        ("production_shift", dict(data["production_shift"][0], produced_tons="-1.000")),
        ("equipment_shift", dict(data["equipment_shift"][0], operating_minutes=481)),
        ("cost_transaction", dict(data["cost_transaction"][0], cost_center_id="UNKNOWN")),
        ("telemetry_reading", dict(data["telemetry_reading"][0], equipment_id="UNKNOWN")),
    ]

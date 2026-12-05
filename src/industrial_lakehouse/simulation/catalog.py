"""Reconciled 19-entity dev catalog. Deterministic synthetic fixtures only."""
from industrial_lakehouse.simulation.dev_profile import (
    FLEET, equipment, equipment_shifts, production, telemetry,
)
from industrial_lakehouse.simulation.enterprise import costs, downtime, targets, work_orders


def reference_data():
    return {
        "site": [{"site_id": "N01", "name": "North Demo", "timezone": "America/Sao_Paulo"}],
        "area": [{"area_id": "A-N01-OPS", "site_id": "N01", "name": "Operations"}],
        "equipment_type": [{"equipment_type": code, "name": code} for code in FLEET],
        "component": [{"component_id": row["equipment_id"] + "-MAIN",
                       "equipment_id": row["equipment_id"], "name": "Main component"}
                      for row in equipment()],
        "cost_center": [{"cost_center_id": "CC-N01-OPS", "site_id": "N01", "name": "Operations"}],
        "shift": [{"shift_id": str(hour), "start_local": f"{hour:02}:00:00",
                   "duration_minutes": 480} for hour in (0, 8, 16)],
        "process": [{"process_id": code, "name": code} for code in ("EXTRACTION", "CRUSHING")],
        "failure_type": [{"failure_type_id": "F-MECH", "name": "Mechanical"}],
        "maintenance_type": [{"maintenance_type": code, "name": code}
                             for code in ("PREVENTIVE", "CORRECTIVE", "PREDICTIVE")],
    }


def failures():
    for index, event in enumerate(downtime()):
        if index % 30 == 1:
            yield {
                "failure_event_id": "F-" + event["downtime_event_id"],
                "equipment_id": event["equipment_id"], "failure_type_id": "F-MECH",
                "occurred_at": event["start_at"], "restored_at": event["end_at"],
                "eligible_for_mtbf": True, "source_sequence": "1",
            }


def budgets():
    yield {"site_id": "N01", "cost_center_id": "CC-N01-OPS", "month": "2025-01-01",
           "plan_version": 1, "approved_at": "2024-12-31T15:00:00Z",
           "amount": "35000.00", "currency": "BRL"}


def catalog():
    return dict(reference_data(),
                equipment=[dict(row, source_sequence="1") for row in equipment()],
                production_shift=list(production()), production_target=list(targets()),
                equipment_shift=list(equipment_shifts()), work_order=list(work_orders()),
                telemetry_reading=[dict(row, schema_version="0.2.0") for row in telemetry()],
                cost_transaction=list(costs()), failure_event=list(failures()),
                downtime_event=list(downtime()), operating_budget=list(budgets()))

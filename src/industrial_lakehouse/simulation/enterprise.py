"""Small deterministic enterprise fixture, derived from the dev profile."""
from datetime import datetime, timedelta

from industrial_lakehouse.simulation.dev_profile import equipment_shifts, production, utc


def targets():
    for row in production():
        yield {
            "target_id": "T-" + row["production_id"], "site_id": row["site_id"],
            "process_id": row["process_id"], "shift_start": row["shift_start"],
            "target_tons": "1150.000" if row["process_id"] == "EXTRACTION" else "800.000",
            "measurement_basis": row["measurement_basis"], "plan_version": 1,
            "approved_at": "2024-12-31T15:00:00Z",
        }


def downtime():
    for shift in equipment_shifts():
        start = datetime.fromisoformat(shift["shift_start"])
        unavailable = 480 - shift["operating_minutes"] - shift["idle_minutes"]
        if unavailable:
            yield {
                "downtime_event_id": "DT-" + shift["equipment_id"] + "-" + shift["shift_start"],
                "equipment_id": shift["equipment_id"],
                "start_at": utc(start + timedelta(minutes=480 - unavailable)),
                "end_at": utc(start + timedelta(hours=8)),
                "reason": "MAINTENANCE", "source_sequence": "1",
            }


def work_orders():
    # Selected completed interventions, not every interval classified as a failure.
    for index, event in enumerate(downtime()):
        if index % 30:
            continue
        minutes = int((datetime.fromisoformat(event["end_at"]) -
                       datetime.fromisoformat(event["start_at"])).total_seconds() / 60)
        yield {
            "work_order_id": "WO-" + event["downtime_event_id"],
            "equipment_id": event["equipment_id"], "maintenance_type": "PREVENTIVE",
            "failure_event_id": None, "opened_at": event["start_at"],
            "started_at": event["start_at"], "finished_at": event["end_at"],
            "labor_hours": f"{minutes / 60:.3f}", "estimated_labor_hours": "2.000",
            "active_repair_minutes": minutes, "status": "CLOSED", "source_sequence": "1",
        }


def costs():
    for day in range(1, 31):
        yield {
            "transaction_id": f"C-{day:03}", "posting_date": f"2025-01-{day:02}",
            "site_id": "N01", "cost_center_id": "CC-N01-OPS", "equipment_id": None,
            "cost_category": "OPERATIONS", "amount": "1200.00", "currency": "BRL",
            "transaction_type": "POSTING", "source_sequence": "1",
            "reversal_of_transaction_id": None,
        }

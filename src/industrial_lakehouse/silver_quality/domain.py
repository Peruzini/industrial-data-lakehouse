"""Business rules for structurally valid snapshot records."""
from datetime import datetime
from decimal import Decimal


def validate_domain(entity, row):
    reasons = []

    def require(condition, code):
        if not condition:
            reasons.append(code)

    def nonnegative(*fields):
        for field in fields:
            value = row.get(field)
            if value is not None:
                require(Decimal(str(value)) >= 0, f"DQ_NEGATIVE:{field}")

    def chronological(*fields):
        values = [datetime.fromisoformat(row[f]) for f in fields if row.get(f) is not None]
        require(values == sorted(values), "DQ_TIME_ORDER:" + ",".join(fields))

    if entity == "equipment":
        require(Decimal(row["nominal_capacity"]) > 0, "DQ_CAPACITY")
    elif entity in {"production_shift", "production_target"}:
        field = "produced_tons" if entity == "production_shift" else "target_tons"
        nonnegative(field)
        if entity == "production_shift":
            require(0 <= row["operating_minutes"] <= 480, "DQ_SHIFT_DURATION")
        else:
            require(row["plan_version"] >= 1, "DQ_PLAN_VERSION")
    elif entity == "equipment_shift":
        scheduled, operating, idle = (row[f] for f in (
            "scheduled_minutes", "operating_minutes", "idle_minutes"))
        require(0 <= operating and 0 <= idle and operating + idle <= scheduled <= 480,
                "DQ_SHIFT_BALANCE")
        nonnegative("fuel_liters", "energy_kwh")
    elif entity == "work_order":
        chronological("opened_at", "started_at", "finished_at")
        nonnegative("labor_hours", "estimated_labor_hours", "active_repair_minutes")
        if row["status"] == "CLOSED":
            require(row["finished_at"] is not None, "DQ_CLOSED_WITHOUT_FINISH")
        if row["active_repair_minutes"] is not None:
            require(row["started_at"] is not None, "DQ_REPAIR_WITHOUT_START")
            if row["started_at"] and row["finished_at"]:
                elapsed = (datetime.fromisoformat(row["finished_at"]) -
                           datetime.fromisoformat(row["started_at"])).total_seconds() / 60
                require(row["active_repair_minutes"] <= elapsed, "DQ_REPAIR_EXCEEDS_ELAPSED")
    elif entity == "failure_event":
        chronological("occurred_at", "restored_at")
    elif entity == "downtime_event":
        if row["end_at"] is not None:
            require(datetime.fromisoformat(row["end_at"]) >
                    datetime.fromisoformat(row["start_at"]), "DQ_DOWNTIME_INTERVAL")
    elif entity == "telemetry_reading":
        nonnegative("vibration_mm_s", "pressure_bar", "engine_rpm")
        # No invented universal temperature or equipment-specific sensor bounds.
    elif entity == "cost_transaction":
        if row["transaction_type"] == "REVERSAL":
            require(row["reversal_of_transaction_id"] is not None, "DQ_REVERSAL_WITHOUT_ORIGIN")
            require(row["reversal_of_transaction_id"] != row["transaction_id"], "DQ_SELF_REVERSAL")
        else:
            require(row["reversal_of_transaction_id"] is None, "DQ_POSTING_WITH_REVERSAL_REF")
    elif entity == "operating_budget":
        require(row["month"].endswith("-01"), "DQ_BUDGET_MONTH")
        require(row["plan_version"] >= 1, "DQ_PLAN_VERSION")
        require(row["currency"] == "BRL", "DQ_BUDGET_CURRENCY")
        nonnegative("amount")
    elif entity == "shift":
        require(row["start_local"] in {"00:00:00", "08:00:00", "16:00:00"}
                and row["duration_minutes"] == 480, "DQ_SHIFT_DEFINITION")
    return sorted(reasons)

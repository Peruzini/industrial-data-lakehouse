"""Product eligibility checks for unavailable measures, not invented values."""


def verify_eligibility(product, row):
    errors = []
    if product == "mart_equipment_reliability":
        if not row["coverage_complete"]:
            for field in ("availability", "utilization", "mtbf_hours"):
                if row[field] is not None:
                    errors.append("INCOMPLETE_EXPOSURE:" + field)
        if row["mttr_hours"] is not None:
            errors.append("UNSUPPORTED_REPAIR_HISTORY")
    elif product == "mart_operating_costs" and row["cost_per_ton"] is not None:
        errors.append("UNSUPPORTED_COST_ALLOCATION")
    elif product == "mart_maintenance_backlog":
        if row["is_open"] and row["remaining_labor_hours"] is not None:
            errors.append("UNSUPPORTED_REMAINING_ESTIMATE")
    return errors

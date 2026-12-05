"""Bounded reference contract and referential checks; no raw mutation."""
from datetime import date, datetime, time, timedelta
import math
import re


def type_valid(value, type_name):
    if type_name.startswith("enum:"):
        return isinstance(value, str) and value in type_name[5:].split("|")
    if type_name.startswith("decimal"):
        match = re.fullmatch(r"decimal\((\d+),(\d+)\)", type_name)
        if not match or not isinstance(value, str):
            return False
        precision, scale = map(int, match.groups())
        if not re.fullmatch(r"-?(0|[1-9]\d*)(\.\d+)?", value):
            return False
        whole, _, frac = value.lstrip("-").partition(".")
        return len(whole.lstrip("0")) <= precision - scale and len(frac) <= scale
    if type_name == "integer":
        return type(value) is int
    if type_name == "boolean":
        return type(value) is bool
    if type_name == "double":
        return type(value) in (int, float) and math.isfinite(value)
    if type_name == "string":
        return isinstance(value, str)
    if not isinstance(value, str):
        return False
    try:
        if type_name == "timestamp_utc":
            return datetime.fromisoformat(value).utcoffset() == timedelta(0)
        if type_name == "date":
            return date.fromisoformat(value).isoformat() == value
        if type_name == "time":
            return time.fromisoformat(value).tzinfo is None
    except ValueError:
        return False
    return False


def validate_snapshot(row, spec):
    if not isinstance(row, dict):
        return ["DQ_NOT_OBJECT"]
    fields = {f["name"]: f for f in spec["fields"]}
    reasons = [f"DQ_UNKNOWN:{k}" for k in sorted(set(row) - fields.keys())]
    for name, field in fields.items():
        if name not in row:
            reasons.append(f"DQ_MISSING:{name}")
        elif row[name] is None:
            if not field["nullable"] or name in spec["key"]:
                reasons.append(f"DQ_NULL:{name}")
        elif not type_valid(row[name], field["type"]):
            reasons.append(f"DQ_TYPE:{name}")
        elif name in spec["key"] and isinstance(row[name], str) and not row[name].strip():
            reasons.append(f"DQ_EMPTY_KEY:{name}")
    return sorted(reasons)


# Candidate relation catalog; explicit compound keys for site/center.
RELATIONS = {
    "equipment": [(("site_id",), "site", ("site_id",)),
                  (("equipment_type",), "equipment_type", ("equipment_type",))],
    "area": [(("site_id",), "site", ("site_id",))],
    "component": [(("equipment_id",), "equipment", ("equipment_id",))],
    "cost_center": [(("site_id",), "site", ("site_id",))],
    "production_shift": [(("site_id",), "site", ("site_id",)),
                         (("process_id",), "process", ("process_id",))],
    "production_target": [(("site_id",), "site", ("site_id",)),
                          (("process_id",), "process", ("process_id",))],
    "equipment_shift": [(("equipment_id",), "equipment", ("equipment_id",))],
    "work_order": [(("equipment_id",), "equipment", ("equipment_id",)),
                   (("maintenance_type",), "maintenance_type", ("maintenance_type",)),
                   (("failure_event_id",), "failure_event", ("failure_event_id",))],
    "telemetry_reading": [(("equipment_id",), "equipment", ("equipment_id",))],
    "cost_transaction": [(("site_id", "cost_center_id"), "cost_center",
                          ("site_id", "cost_center_id")),
                         (("equipment_id",), "equipment", ("equipment_id",)),
                         (("reversal_of_transaction_id",), "cost_transaction",
                          ("transaction_id",))],
    "failure_event": [(("equipment_id",), "equipment", ("equipment_id",)),
                      (("failure_type_id",), "failure_type", ("failure_type_id",))],
    "downtime_event": [(("equipment_id",), "equipment", ("equipment_id",))],
    "operating_budget": [(("site_id", "cost_center_id"), "cost_center",
                          ("site_id", "cost_center_id"))],
}


def reference_index(accepted):
    keys = {(target, remote) for links in RELATIONS.values() for _, target, remote in links}
    return {(target, remote): {tuple(row[k] for k in remote)
                               for row in accepted.get(target, [])}
            for target, remote in keys}


def validate_references(entity, row, index):
    """Call after schema validation; nullable single FKs may be null."""
    reasons = []
    for local, target, remote in RELATIONS.get(entity, []):
        values = tuple(row[k] for k in local)
        if len(local) == 1 and values[0] is None:
            continue
        if values not in index[(target, remote)]:
            reasons.append("DQ_FK:" + ",".join(local) + "->" + target)
    return sorted(reasons)

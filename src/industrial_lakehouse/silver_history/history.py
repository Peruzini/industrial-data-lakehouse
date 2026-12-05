"""Pure reference SCD2 history; Delta persistence follows the reference."""
from datetime import datetime, timedelta
import hashlib
import json
from itertools import groupby


def instant(value):
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() != timedelta(0):
        raise ValueError("effective timestamp must be UTC")
    return parsed


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def rebuild(asset_id, events, tracked_fields):
    """Rebuild a single asset from immutable events, independent of arrival order.

    Input: asset_id, effective_at UTC, sequence integer, operation, values.
    Same effective time collapses to final state; DELETE closes interval.
    Returns history and event-level audit. No external writes.
    """
    tracked = set(tracked_fields)
    if not tracked:
        raise ValueError("tracked fields required")
    unique = {}
    duplicates = 0
    for event in events:
        if event["asset_id"] != asset_id or type(event["sequence"]) is not int:
            raise ValueError("invalid event identity")
        if event["sequence"] < 0:
            raise ValueError("invalid sequence")
        key = (instant(event["effective_at"]), event["sequence"])
        normalized = dict(event, effective_at=key[0].isoformat())
        if key in unique:
            if canonical(unique[key]) != canonical(normalized):
                raise ValueError("conflicting event identity")
            duplicates += 1
        unique[key] = normalized
    state = None
    history = []
    audit = []
    for when, group in groupby(sorted(unique), key=lambda key: key[0]):
        previous = None if state is None else dict(state)
        for key in group:
            event = unique[key]
            op, values = event["operation"], event["values"]
            if not isinstance(values, dict) or not set(values) <= tracked:
                raise ValueError("unknown change field")
            if op == "INSERT":
                if state is not None or set(values) != tracked:
                    raise ValueError("insert requires full image and no active state")
                state = dict(values)
            elif op == "UPDATE":
                if state is None:
                    raise ValueError("update without active state")
                state.update(values)
            elif op == "DELETE":
                if state is None or values:
                    raise ValueError("delete requires active state and empty patch")
                state = None
            else:
                raise ValueError("invalid operation")
            audit.append({"effective_at": when.isoformat(), "sequence": key[1],
                          "operation": op})
        if previous == state:
            continue
        if history and history[-1]["valid_to"] is None:
            history[-1]["valid_to"] = when.isoformat()
            history[-1]["is_current"] = False
        if state is not None:
            version_id = hashlib.sha256(canonical([
                asset_id, when.isoformat(), state
            ]).encode()).hexdigest()
            history.append({"asset_id": asset_id, "version_id": version_id,
                            "valid_from": when.isoformat(), "valid_to": None,
                            "is_current": True, "values": dict(state)})
    return history, {"events": audit, "duplicates": duplicates}

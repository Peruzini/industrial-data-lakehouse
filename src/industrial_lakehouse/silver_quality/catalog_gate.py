"""Reference catalog acceptance with duplicate and dependency rejection propagation."""
from collections import Counter

from industrial_lakehouse.silver_quality.domain import validate_domain
from industrial_lakehouse.silver_quality.rules import (
    reference_index, validate_references, validate_snapshot,
)


def classify_catalog(data, specs):
    """Reference only: bounded dev rows, reasons by original entity/index."""
    accepted = {}
    rejected = {}
    for entity, rows in data.items():
        if entity not in specs:
            rejected.update({(entity, i): ["DQ_UNKNOWN_ENTITY"] for i in range(len(rows))})
            continue
        spec = specs[entity]
        valid = []
        for index, row in enumerate(rows):
            reasons = validate_snapshot(row, spec)
            if not reasons:
                reasons = validate_domain(entity, row)
            if reasons:
                rejected[(entity, index)] = reasons
            else:
                valid.append((index, row))
        def key(row):
            return tuple(row[k] for k in spec["key"])
        counts = Counter(key(row) for _, row in valid)
        accepted[entity] = []
        for index, row in valid:
            if counts[key(row)] > 1:
                rejected[(entity, index)] = ["DQ_DUPLICATE_KEY"]
            else:
                accepted[entity].append((index, row))
    # Monotonic removals until all remaining parents are themselves accepted.
    while True:
        index = reference_index({e: [row for _, row in rows] for e, rows in accepted.items()})
        removed = 0
        for entity, rows in accepted.items():
            remaining = []
            for number, row in rows:
                reasons = validate_references(entity, row, index)
                if reasons:
                    rejected[(entity, number)] = reasons
                    removed += 1
                else:
                    remaining.append((number, row))
            accepted[entity] = remaining
        if not removed:
            break
    return accepted, rejected

"""Independent, small reference arithmetic for C4, not production code."""
from datetime import datetime
from decimal import Decimal


def ratio(numerator: Decimal, denominator: Decimal) -> Decimal | None:
    if denominator < 0:
        raise ValueError("negative denominator")
    return numerator / denominator if denominator else None


def downtime_minutes(intervals, start: datetime, end: datetime) -> Decimal:
    if end <= start:
        raise ValueError("invalid window")
    clipped = []
    for left, right in intervals:
        if right <= left:
            raise ValueError("invalid downtime interval")
        a, b = max(start, left), min(end, right)
        if a < b:
            clipped.append((a, b))
    merged = []
    for a, b in sorted(clipped):
        if not merged or a > merged[-1][1]:
            merged.append((a, b))
        else:
            merged[-1] = (merged[-1][0], max(b, merged[-1][1]))
    micros = sum(
        ((b - a).days * 86400 + (b - a).seconds) * 1_000_000 + (b - a).microseconds
        for a, b in merged
    )
    return Decimal(micros) / Decimal(60_000_000)


def selected_target(rows, key, cutoff: datetime):
    """key = (site, process, shift_start, basis). Reject ambiguous top revision."""
    eligible = [r for r in rows if tuple(r["key"]) == key and r["approved_at"] <= cutoff]
    if not eligible:
        return None
    highest = max(r["version"] for r in eligible)
    selected = [r for r in eligible if r["version"] == highest]
    if len(selected) != 1:
        raise ValueError("ambiguous revision")
    return Decimal(selected[0]["tons"])


def signed_cost(rows, currency: str) -> Decimal:
    if any(row["currency"] != currency for row in rows):
        raise ValueError("mixed currency")
    if len({row["id"] for row in rows}) != len(rows):
        raise ValueError("duplicate posting")
    return sum((Decimal(row["amount"]) for row in rows), Decimal(0))


def matched_variance(actual, target):
    if tuple(actual["key"]) != tuple(target["key"]):
        raise ValueError("incompatible grain or measurement basis")
    return Decimal(actual["tons"]) - Decimal(target["tons"])

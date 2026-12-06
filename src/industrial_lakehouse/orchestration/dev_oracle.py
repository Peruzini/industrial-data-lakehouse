"""Independent synthetic-source reconciliation, deliberately not Gold code."""
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

TZ = ZoneInfo("America/Sao_Paulo")


def local_day(value):
    return datetime.fromisoformat(value).astimezone(TZ).date()


def expected_marts(data, asset, start, end):
    def accepted(rows, clock):
        return [row for row in rows if not (
            row.get("equipment_id") == asset and start <= datetime.fromisoformat(row[clock]) < end)]
    production = defaultdict(Decimal)
    target = defaultdict(Decimal)
    for row in data["production_shift"]:
        key = (row["site_id"], local_day(row["shift_start"]), row["process_id"],
               row["measurement_basis"])
        production[key] += Decimal(row["produced_tons"])
    for row in data["production_target"]:
        key = (row["site_id"], local_day(row["shift_start"]), row["process_id"],
               row["measurement_basis"])
        target[key] += Decimal(row["target_tons"])
    shifts = accepted(data["equipment_shift"], "shift_start")
    downtime = accepted(data["downtime_event"], "start_at")
    failures = accepted(data["failure_event"], "occurred_at")
    orders = accepted(data["work_order"], "opened_at")
    by_asset = defaultdict(list)
    for row in downtime:
        by_asset[row["equipment_id"]].append((
            datetime.fromisoformat(row["start_at"]), datetime.fromisoformat(row["end_at"])))
    from datetime import timedelta
    daily = defaultdict(lambda: [0, 0, 0, 0])
    for row in shifts:
        a = datetime.fromisoformat(row["shift_start"])
        b = a + timedelta(hours=8)
        intervals = sorted((max(a, interval_start), min(b, interval_end)) for interval_start, interval_end in by_asset[row["equipment_id"]]
                           if interval_start < b and interval_end > a)
        merged = []
        for left, right in intervals:
            if merged and left <= merged[-1][1]:
                merged[-1] = (merged[-1][0], max(right, merged[-1][1]))
            else:
                merged.append((left, right))
        down = sum((right - left).total_seconds() / 60 for left, right in merged)
        key = (row["equipment_id"], local_day(row["shift_start"]))
        vals = daily[key]
        vals[0] += row["scheduled_minutes"]
        vals[1] += row["scheduled_minutes"] - down
        vals[2] += row["operating_minutes"]
        vals[3] += 1
    failure_counts = defaultdict(int)
    for row in failures:
        if row["eligible_for_mtbf"]:
            failure_counts[(row["equipment_id"], local_day(row["occurred_at"]))] += 1
    return production, target, daily, failure_counts, orders

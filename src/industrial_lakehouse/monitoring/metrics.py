"""Sanitized run metrics; no raw payload or credential logging."""
from datetime import datetime, timedelta


def utc(value):
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() != timedelta(0):
        raise ValueError("UTC required")
    return parsed


def count(value):
    if type(value) is not int or value < 0:
        raise ValueError("invalid nonnegative count")
    return value


def stage_metric(receipt):
    elapsed = (utc(receipt["finished_at"]) - utc(receipt["started_at"])).total_seconds()
    if elapsed < 0 or receipt["status"] not in {"PASS", "FAIL"}:
        raise ValueError("invalid stage outcome")
    return dict(run_id=receipt["run_id"], stage=receipt["stage"],
                status=receipt["status"], duration_seconds=elapsed)


def quality_metric(manifest):
    total = count(manifest["snapshot_input"])
    rejected = count(manifest["rejected_events"])
    accepted = sum(count(v) for v in manifest["accepted_counts"].values())
    if total != accepted + rejected:
        raise ValueError("Silver count reconciliation failed")
    return dict(input_count=total, accepted_count=accepted, rejected_count=rejected,
                rejection_fraction=rejected / total if total else None)


def freshness_metric(observed_at, cutoff):
    age = (utc(observed_at) - utc(cutoff)).total_seconds()
    if age < 0:
        raise ValueError("cutoff after observation")
    return age


def decisions(stages, quality, age_seconds, incomplete_days, *,
              rejection_limit=0.02, freshness_limit_seconds=86400):
    """Dev thresholds, not a contracted SLA; no external delivery."""
    if not 0 <= rejection_limit <= 1 or freshness_limit_seconds < 0:
        raise ValueError("invalid thresholds")
    count(incomplete_days)
    if age_seconds < 0:
        raise ValueError("invalid freshness")
    alerts = []
    for stage in stages:
        if stage["status"] == "FAIL":
            alerts.append(dict(code="STAGE_FAILED", severity="CRITICAL", stage=stage["stage"]))
    fraction = quality["rejection_fraction"]
    if fraction is None:
        alerts.append(dict(code="NO_SILVER_INPUT", severity="CRITICAL"))
    elif fraction > rejection_limit:
        alerts.append(dict(code="QUALITY_THRESHOLD", severity="WARNING"))
    if age_seconds > freshness_limit_seconds:
        alerts.append(dict(code="STALE_INPUT", severity="WARNING"))
    if incomplete_days:
        alerts.append(dict(code="INCOMPLETE_EXPOSURE", severity="WARNING"))
    return {"gate": "FAIL" if any(a["severity"] == "CRITICAL" for a in alerts) else "PASS",
            "alerts": alerts}

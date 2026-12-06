"""Persistent run observability and idempotent local alert outbox."""
import hashlib
import json

from industrial_lakehouse.monitoring.metrics import (
    decisions, freshness_metric, quality_metric, stage_metric,
)
from industrial_lakehouse.operations.state import atomic_json

STAGES = ("sources", "bronze", "silver", "gold", "governance", "lineage")


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def stable_id(run_id, alert):
    return hashlib.sha256(json.dumps([run_id, alert], sort_keys=True).encode()).hexdigest()


def immutable(path, result):
    if path.exists():
        if json.loads(path.read_text()) != result:
            raise ValueError("immutable monitoring artifact conflict")
        return
    atomic_json(path, result)


def report(directory, *, logical_observed_at, incomplete_days, missing_shifts):
    silver_path = directory / "silver-data/publication.json"
    gold_path = directory / "gold-data/publication.json"
    silver = json.loads(silver_path.read_text())
    gold = json.loads(gold_path.read_text())
    if silver.get("gate") != "PASS" or gold.get("gate") != "PASS":
        raise ValueError("unpublished input")
    silver_hash = hashlib.sha256(json.dumps(silver, sort_keys=True).encode()).hexdigest()
    if (gold["silver_manifest_hash"] != silver_hash
            or silver["input_bronze_version"] != gold["input_bronze_version"]):
        raise ValueError("publication identity mismatch")
    stage_rows = []
    for stage in STAGES:
        receipt = json.loads((directory / (stage + ".json")).read_text())
        if receipt["run_id"] != directory.name or receipt["stage"] != stage:
            raise ValueError("stage receipt mismatch")
        stage_rows.append(stage_metric(receipt))
    attempts = []
    ids = set()
    for path in sorted((directory / "attempts").glob("*.json")):
        raw = json.loads(path.read_text())
        if raw["run_id"] != directory.name:
            raise ValueError("attempt run mismatch")
        if raw["stage"] == "observe":
            continue  # current/prior observe attempts cannot alter its own immutable report
        if raw["stage"] not in STAGES or raw["attempt_id"] in ids:
            raise ValueError("invalid attempt identity")
        ids.add(raw["attempt_id"])
        metric = stage_metric(raw)
        code = raw["error_code"]
        if code not in {None, "TRANSIENT", "STAGE_FAILED"}:
            raise ValueError("invalid sanitized error code")
        attempts.append(dict(metric, attempt_id=raw["attempt_id"], error_code=code))
    for stage in STAGES:
        if not any(a["stage"] == stage and a["status"] == "PASS" for a in attempts):
            raise ValueError("missing successful attempt evidence")
    quality = quality_metric(silver)
    age = freshness_metric(logical_observed_at, gold["cutoff"])
    decision = decisions(stage_rows, quality, age, incomplete_days)
    for stage in STAGES:
        if any(a["stage"] == stage and a["status"] == "FAIL" for a in attempts):
            decision["alerts"].append(dict(code="RECOVERED_STAGE_FAILURE",
                                           severity="WARNING", stage=stage))
    if type(missing_shifts) is not int or missing_shifts < 0:
        raise ValueError("invalid missing shift count")
    alerts = [dict(a, alert_id=stable_id(directory.name, a), delivery="LOCAL_OUTBOX")
              for a in decision["alerts"]]
    result = dict(schema_version=1, run_id=directory.name, gate=decision["gate"],
                  source_bronze_version=silver["input_bronze_version"],
                  silver_manifest_hash=silver_hash, gold_manifest_hash=digest(gold_path),
                  stages=stage_rows, attempts=attempts, quality=quality,
                  logical_observed_at=logical_observed_at, cutoff=gold["cutoff"],
                  freshness_seconds=age, freshness_scope="synthetic_scenario_clock",
                  incomplete_equipment_days=incomplete_days, missing_shifts=missing_shifts,
                  alerts=alerts)
    return result


def persist_report(directory, result):
    path = directory / "monitoring.json"
    outbox = directory / "alerts"
    immutable(path, result)
    paths = [path]
    for alert in result["alerts"]:
        target = outbox / (alert["alert_id"] + ".json")
        immutable(target, dict(run_id=result["run_id"], **alert))
        paths.append(target)
    return {"artifacts": {str(p.relative_to(directory)): digest(p) for p in paths},
            "alerts": len(result["alerts"]), "gate": result["gate"],
            "attempts": len(result["attempts"])}


def run(directory):
    from industrial_lakehouse.spark import create_local_session
    from pyspark.sql import functions as F
    gold = json.loads((directory / "gold-data/publication.json").read_text())
    version = gold["products"]["mart_equipment_reliability"]["version"]
    spark = create_local_session(str(directory / "warehouse"))
    try:
        rows = (spark.read.format("delta").option("versionAsOf", version)
                .load(str(directory / "gold-data/mart_equipment_reliability")))
        if rows.count() != gold["products"]["mart_equipment_reliability"]["count"]:
            raise ValueError("reliability count mismatch")
        result = rows.agg(F.sum(F.when(~F.col("coverage_complete"), 1).otherwise(0)).alias("days"),
                          F.sum("missing_shifts").alias("shifts")).first()
        if result.days is None or result.shifts is None:
            raise ValueError("missing coverage metrics")
        monitoring = report(directory, logical_observed_at="2025-02-02T03:00:00Z",
                            incomplete_days=result.days, missing_shifts=result.shifts)
    finally:
        spark.stop()
    output = persist_report(directory, monitoring)
    if monitoring["gate"] != "PASS":
        raise ValueError("critical monitoring gate")
    return output

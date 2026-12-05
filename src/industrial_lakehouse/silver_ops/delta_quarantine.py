"""Durable single-writer Delta quarantine, stable identity and verified readback."""
from datetime import datetime, timedelta
import json

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from industrial_lakehouse.silver_ops.quarantine import quarantine_key

FIELDS = ("quarantine_id", "event_identity", "rule_id", "rule_version", "source",
          "entity", "batch_id", "record_hash", "bronze_locator", "observed_at",
          "status", "resolution")
SCHEMA = ", ".join(f"{field} string" for field in FIELDS)


def _utc(value):
    if datetime.fromisoformat(value).utcoffset() != timedelta(0):
        raise ValueError("UTC timestamp required")


def _read(spark, path, key):
    rows = (spark.read.format("delta").load(path)
            .where(F.col("quarantine_id") == key).collect())
    if len(rows) > 1:
        raise ValueError("duplicate quarantine identity")
    return rows[0].asDict() if rows else None


def _version(spark, path):
    return DeltaTable.forPath(spark, path).history(1).select("version").first().version


def record(spark, path, event):
    """One rejection per event/rule/version; exact replay does not write."""
    path = str(path)
    required = FIELDS[1:10]
    if any(not isinstance(event.get(k), str) or not event[k] for k in required):
        raise ValueError("missing quarantine provenance")
    _utc(event["observed_at"])
    key = quarantine_key(event["event_identity"], event["rule_id"], event["rule_version"])
    row = dict(event, quarantine_id=key, status="OPEN", resolution=None)
    exists = DeltaTable.isDeltaTable(spark, path)
    if exists:
        previous = _read(spark, path, key)
        if previous:
            if any(previous[k] != row[k] for k in required if k != "observed_at"):
                raise ValueError("conflicting quarantine provenance")
            return {"id": key, "version": _version(spark, path), "inserted": False}
    frame = spark.createDataFrame([tuple(row[k] for k in FIELDS)], SCHEMA)
    if not exists:
        frame.write.format("delta").mode("errorifexists").save(path)
    else:
        (DeltaTable.forPath(spark, path).alias("t").merge(
            frame.alias("s"), "t.quarantine_id = s.quarantine_id"
        ).whenNotMatchedInsertAll().execute())
    if _read(spark, path, key) != {k: row[k] for k in FIELDS}:
        raise ValueError("quarantine readback mismatch")
    return {"id": key, "version": _version(spark, path), "inserted": True}


def resolve(spark, path, key, *, reprocess_run_id, corrected_event_identity,
            resolved_at, verified):
    """Verified corrected-output flag is supplied by the integration caller."""
    if verified is not True or not reprocess_run_id or not corrected_event_identity:
        raise ValueError("verified correction required")
    _utc(resolved_at)
    path = str(path)
    previous = _read(spark, path, key)
    if previous is None:
        raise ValueError("unknown quarantine identity")
    if datetime.fromisoformat(resolved_at) < datetime.fromisoformat(previous["observed_at"]):
        raise ValueError("resolution before observation")
    resolution = json.dumps(dict(reprocess_run_id=reprocess_run_id,
                                 corrected_event_identity=corrected_event_identity,
                                 resolved_at=resolved_at), sort_keys=True)
    if previous["status"] == "RESOLVED":
        if previous["resolution"] != resolution:
            raise ValueError("conflicting resolution")
        return {"version": _version(spark, path), "changed": False}
    table = DeltaTable.forPath(spark, path)
    table.update((F.col("quarantine_id") == key) & (F.col("status") == "OPEN"),
                 {"status": F.lit("RESOLVED"), "resolution": F.lit(resolution)})
    current = _read(spark, path, key)
    if current["status"] != "RESOLVED" or current["resolution"] != resolution:
        raise ValueError("resolution readback mismatch")
    return {"version": _version(spark, path), "changed": True}


def metrics(spark, path):
    return [r.asDict() for r in spark.read.format("delta").load(str(path))
            .groupBy("entity", "rule_id", "status").count().collect()]


def record_many(spark, path, events):
    """Bounded bulk insert and readback, preserving existing resolution state."""
    path = str(path)
    required = FIELDS[1:10]
    desired = {}
    for event in events:
        if any(not isinstance(event.get(k), str) or not event[k] for k in required):
            raise ValueError("missing quarantine provenance")
        _utc(event["observed_at"])
        key = quarantine_key(event["event_identity"], event["rule_id"], event["rule_version"])
        row = {k: event[k] for k in required}
        row.update(quarantine_id=key, status="OPEN", resolution=None)
        if key in desired and desired[key] != row:
            raise ValueError("conflicting rejection in batch")
        desired[key] = row
    if not desired:
        return None
    exists = DeltaTable.isDeltaTable(spark, path)
    ids = spark.createDataFrame([(k,) for k in desired], "quarantine_id string")

    def matching():
        rows = (spark.read.format("delta").load(path)
                .join(ids, "quarantine_id", "inner").collect())
        result = {r.quarantine_id: r.asDict() for r in rows}
        if len(result) != len(rows):
            raise ValueError("duplicate quarantine identity")
        return result

    prior = matching() if exists else {}
    for key, old in prior.items():
        if any(old[k] != desired[key][k] for k in required if k != "observed_at"):
            raise ValueError("conflicting quarantine provenance")
    new = [row for key, row in desired.items() if key not in prior]
    if new:
        frame = spark.createDataFrame([tuple(row[k] for k in FIELDS) for row in new], SCHEMA)
        if not exists:
            frame.write.format("delta").mode("errorifexists").save(path)
        else:
            (DeltaTable.forPath(spark, path).alias("t")
             .merge(frame.alias("s"), "t.quarantine_id = s.quarantine_id")
             .whenNotMatchedInsertAll().execute())
    expected = dict(desired, **prior)
    if matching() != expected:
        raise ValueError("bulk quarantine readback mismatch")
    return _version(spark, path)

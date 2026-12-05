"""Spark grouped reference rebuild and single-table Delta SCD2 reconciliation."""
import json

from delta.tables import DeltaTable
from pyspark.sql import functions as F, types as T

from industrial_lakehouse.silver_history.history import rebuild

TRACKED = ("site_id", "criticality", "status")
HISTORY = T.ArrayType(T.StructType([
    T.StructField("asset_id", T.StringType()), T.StructField("version_id", T.StringType()),
    T.StructField("valid_from", T.StringType()), T.StructField("valid_to", T.StringType()),
    T.StructField("is_current", T.BooleanType()), T.StructField("values_json", T.StringType()),
]))
EVENT_SCHEMA = "asset_id string, effective_at string, sequence long, operation string, values_json string"
COLUMNS = ("asset_id", "version_id", "valid_from", "valid_to", "is_current", "values_json")


def _group_history(asset_id, rows):
    events = [
        dict(asset_id=asset_id, effective_at=r.effective_at, sequence=r.sequence,
             operation=r.operation, values=json.loads(r.values_json))
        for r in rows
    ]
    history, _ = rebuild(asset_id, events, TRACKED)
    return [(r["asset_id"], r["version_id"], r["valid_from"], r["valid_to"],
             r["is_current"], json.dumps(r["values"], sort_keys=True))
            for r in history]


def desired_history(events):
    """One executor-side rebuild per affected asset; bounded history per asset."""
    build = F.udf(_group_history, HISTORY)
    grouped = events.groupBy("asset_id").agg(F.collect_list(F.struct(
        "effective_at", "sequence", "operation", "values_json"
    )).alias("events"))
    return (grouped.select(F.explode(build("asset_id", "events")).alias("row"))
            .select("row.*")
            .withColumn("valid_from", F.to_timestamp("valid_from"))
            .withColumn("valid_to", F.to_timestamp("valid_to"))
            .select(*COLUMNS))


def reconcile(spark, all_events, affected, path):
    """Affected keys must be supplied with COMPLETE immutable event history.

    Atomic single-table MERGE; no separate event ledger transaction. Readback
    verifies impacted keys. Caller owns immutable input version and checkpoint.
    """
    path = str(path)
    keys = affected.select("asset_id").distinct()
    events = all_events.join(keys, "asset_id", "inner")
    if keys.join(events.select("asset_id").distinct(), "asset_id", "left_anti").take(1):
        raise ValueError("affected asset without complete event history")
    desired = desired_history(events).cache()
    try:
        desired.count()  # force validation before any write
        if not DeltaTable.isDeltaTable(spark, path):
            desired.write.format("delta").mode("errorifexists").save(path)
        else:
            old = spark.read.format("delta").load(path).join(keys, "asset_id", "inner")
            if old.groupBy("version_id").count().where("count > 1").take(1):
                raise ValueError("duplicate persisted version")
            changed = (desired.alias("s").join(old.alias("t"), "version_id", "left")
                       .where(F.col("t.version_id").isNull()
                              | ~F.col("s.valid_to").eqNullSafe(F.col("t.valid_to"))
                              | ~F.col("s.is_current").eqNullSafe(F.col("t.is_current")))
                       .select(*[F.col("s." + c).alias(c) for c in COLUMNS])
                       .withColumn("_delete", F.lit(False)))
            removed = (old.join(desired.select("version_id"), "version_id", "left_anti")
                       .select(*COLUMNS).withColumn("_delete", F.lit(True)))
            changes = changed.unionByName(removed)
            if changes.take(1):
                mapping = {c: "s." + c for c in COLUMNS}
                (DeltaTable.forPath(spark, path).alias("t")
                 .merge(changes.alias("s"), "t.version_id = s.version_id")
                 .whenMatchedDelete(condition="s._delete")
                 .whenMatchedUpdate(condition="NOT s._delete", set=mapping)
                 .whenNotMatchedInsert(condition="NOT s._delete", values=mapping).execute())
        version = DeltaTable.forPath(spark, path).history(1).select("version").first().version
        readback = (spark.read.format("delta").option("versionAsOf", version).load(path)
                    .join(keys, "asset_id", "inner").select(*COLUMNS))
        if desired.exceptAll(readback).take(1) or readback.exceptAll(desired).take(1):
            raise ValueError("history readback mismatch")
        return {"version": version, "affected_assets": keys.count(),
                "history_rows": readback.count()}
    finally:
        desired.unpersist()

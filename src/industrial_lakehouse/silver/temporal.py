"""Spark point-in-time equipment integrity and whole-shift interval checks."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F

TIME_FIELDS = {
    "production_shift": None, "equipment_shift": "shift_start",
    "telemetry_reading": "event_timestamp", "work_order": "opened_at",
    "failure_event": "occurred_at", "downtime_event": "start_at",
}


def temporal_rejections(spark, accepted, history):
    facts = []
    for entity, entries in accepted.items():
        for meta, row in entries:
            asset = row.get("equipment_id")
            field = TIME_FIELDS.get(entity)
            if asset is None:
                continue
            if field:
                at = datetime.fromisoformat(row[field])
            elif entity == "cost_transaction":
                # Date-only accounting uses local day start, explicitly for this dev policy.
                at = datetime.fromisoformat(row["posting_date"]).replace(
                    tzinfo=ZoneInfo("America/Sao_Paulo"))
            else:
                continue  # static references, including components
            end = at + timedelta(hours=8) if entity == "equipment_shift" else None
            facts.append((meta["event_identity"], asset, at, end))
    frame = spark.createDataFrame(
        facts, "event_identity string, asset_id string, at timestamp, end_at timestamp")
    f, h = frame.alias("f"), history.alias("h")
    matches = (f.join(h, (F.col("f.asset_id") == F.col("h.asset_id"))
                      & (F.col("h.valid_from") <= F.col("f.at"))
                      & (F.col("h.valid_to").isNull()
                         | (F.col("f.end_at").isNull() & (F.col("f.at") < F.col("h.valid_to")))
                         | (F.col("f.end_at").isNotNull()
                            & (F.col("f.end_at") <= F.col("h.valid_to")))), "left")
               .groupBy("f.event_identity").agg(F.count("h.version_id").alias("matches"))
               .where("matches != 1").collect())
    return {r.event_identity: ["DQ_TEMPORAL_FK:equipment"] if r.matches == 0
            else ["DQ_TEMPORAL_AMBIGUOUS:equipment"] for r in matches}

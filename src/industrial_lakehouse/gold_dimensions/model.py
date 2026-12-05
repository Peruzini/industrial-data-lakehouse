"""Deterministic dimension keys, local dates and strict temporal joins."""
from pyspark.sql import functions as F


def keyed(frame, keys, name):
    if not keys or not set(keys) <= set(frame.columns):
        raise ValueError("invalid dimension keys")
    missing = F.lit(False)
    for key in keys:
        missing = missing | F.col(key).isNull()
    if frame.where(missing).take(1) or frame.groupBy(*keys).count().where("count > 1").take(1):
        raise ValueError("null or duplicate dimension key")
    return frame.withColumn(name, F.sha2(F.to_json(F.struct(*[F.col(k) for k in keys])), 256))


def operational_date(timestamp):
    return F.to_date(F.from_utc_timestamp(timestamp, "America/Sao_Paulo"))


def equipment_as_of(facts, history, *, identity="event_identity", instant="event_timestamp"):
    """Strict one-to-one as-of join; no silent fact loss or fanout."""
    f, h = facts.alias("f"), history.alias("h")
    if facts.groupBy(identity).count().where("count > 1").take(1):
        raise ValueError("duplicate fact identity")
    matched = f.join(h, (F.col("f.equipment_id") == F.col("h.asset_id"))
                     & (F.col("h.valid_from") <= F.col("f." + instant))
                     & (F.col("h.valid_to").isNull()
                        | (F.col("f." + instant) < F.col("h.valid_to"))), "left")
    if matched.groupBy(F.col("f." + identity)).agg(
        F.count("h.version_id").alias("matches")
    ).where("matches != 1").take(1):
        raise ValueError("missing or ambiguous historical equipment")
    return matched.select("f.*", F.col("h.version_id").alias("equipment_sk"),
                          F.get_json_object("h.values_json", "$.site_id").alias("historical_site_id"))

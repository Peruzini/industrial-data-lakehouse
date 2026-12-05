"""Typed snapshot tables with provenance and versioned Delta readback."""
from datetime import date, datetime
from decimal import Decimal
import re

from delta.tables import DeltaTable
from pyspark.sql import types as T

META = ("event_identity", "_record_hash", "_source_system", "_batch_id", "_source_uri",
        "_ingested_at", "_schema_version", "_pipeline_run_id", "_source_sequence", "_operation")


def spark_type(kind):
    if kind.startswith("decimal"):
        precision, scale = map(int, re.fullmatch(r"decimal\((\d+),(\d+)\)", kind).groups())
        return T.DecimalType(precision, scale)
    return {
        "integer": T.LongType(), "double": T.DoubleType(), "boolean": T.BooleanType(),
        "date": T.DateType(), "timestamp_utc": T.TimestampType(),
    }.get(kind, T.StringType())


def native(value, kind):
    if value is None:
        return None
    if kind.startswith("decimal"):
        return Decimal(value)
    if kind == "date":
        return date.fromisoformat(value)
    if kind == "timestamp_utc":
        return datetime.fromisoformat(value)
    if kind == "double":
        return float(value)
    return value


def typed_frame(spark, spec, entries):
    fields = spec["fields"]
    schema = T.StructType(
        [T.StructField(f["name"], spark_type(f["type"]), f["nullable"]) for f in fields]
        + [T.StructField(k, T.StringType(), k == "_source_sequence") for k in META]
    )
    rows = [tuple(native(payload[f["name"]], f["type"]) for f in fields)
            + tuple(meta[k] for k in META) for meta, payload in entries]
    return spark.createDataFrame(rows, schema)


def same(left, right):
    return not left.exceptAll(right).take(1) and not right.exceptAll(left).take(1)


def persist_verified(spark, frame, path):
    """Bounded single-writer snapshot reconciliation, not incremental fact MERGE."""
    path = str(path)
    exists = DeltaTable.isDeltaTable(spark, path)
    if not exists or not same(frame, spark.read.format("delta").load(path)):
        mode = "overwrite" if exists else "errorifexists"
        frame.write.format("delta").mode(mode).save(path)
    version = DeltaTable.forPath(spark, path).history(1).select("version").first().version
    readback = spark.read.format("delta").option("versionAsOf", version).load(path)
    if not same(frame, readback):
        raise ValueError("typed table readback mismatch")
    return {"version": version, "count": readback.count()}

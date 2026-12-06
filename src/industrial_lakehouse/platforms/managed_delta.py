"""Managed-table adapter using public Spark SQL/DataFrame APIs, no JVM access."""
from industrial_lakehouse.platforms.naming import qualified


def signature(frame):
    return [(field.name, field.dataType.json()) for field in frame.schema.fields]


def equal_rows(left, right):
    if signature(left) != signature(right):
        return False
    return not left.exceptAll(right).take(1) and not right.exceptAll(left).take(1)


def version(spark, name):
    rows = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").select("version").collect()
    if len(rows) != 1:
        raise ValueError("missing Delta history")
    return rows[0]["version"]


def read_version(spark, parts, pinned_version):
    if type(pinned_version) is not int or pinned_version < 0:
        raise ValueError("invalid Delta version")
    return spark.sql(f"SELECT * FROM {qualified(*parts)} VERSION AS OF {pinned_version}")


def publish_snapshot(spark, parts, frame, *, replay=False):
    """Create only; existing table accepted exclusively on explicit verified replay.

    Not an overwrite or MERGE adapter. A failed verification can leave an
    unpublished table, which needs explicit operator reconciliation.
    """
    name = qualified(*parts)
    exists = spark.catalog.tableExists(name)
    if exists and not replay:
        raise ValueError("managed table already exists")
    if not exists:
        frame.write.format("delta").mode("errorifexists").saveAsTable(name)
    pinned = version(spark, name)
    observed = read_version(spark, parts, pinned)
    if not equal_rows(frame, observed):
        raise ValueError("managed snapshot readback mismatch")
    return {"table": name, "version": pinned, "count": observed.count(),
            "created": not exists, "gate": "PASS"}

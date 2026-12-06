"""Create-only CTAS adapter for Spark Connect; no DataFrameWriter save mode."""
from uuid import uuid4

from industrial_lakehouse.platforms.managed_delta import equal_rows, read_version, version
from industrial_lakehouse.platforms.naming import qualified


def table_exists(spark, parts):
    name = qualified(*parts[:-1])
    # Identifier already validated; exact equality avoids SHOW TABLES LIKE wildcards.
    qualified(*parts)
    return any(row["tableName"] == parts[-1] and not row["isTemporary"]
               for row in spark.sql(f"SHOW TABLES IN {name}").collect())


def publish_sql(spark, parts, frame, *, replay=False, checkpoint=lambda _: None):
    """Use a session-local view and CTAS; never overwrite or silently ignore conflicts."""
    name = qualified(*parts)
    checkpoint("exists")
    exists = table_exists(spark, parts)
    if exists and not replay:
        raise ValueError("managed table already exists")
    if not exists:
        view = "w05_transfer_" + uuid4().hex
        checkpoint("temporary_view")
        frame.createOrReplaceTempView(view)
        try:
            checkpoint("ctas")
            spark.sql(f"CREATE TABLE {name} USING DELTA AS SELECT * FROM {qualified(view)}").collect()
        finally:
            spark.catalog.dropTempView(view)
    checkpoint("history")
    pinned = version(spark, name)
    checkpoint("read_version")
    observed = read_version(spark, parts, pinned)
    checkpoint("equal_rows")
    if not equal_rows(frame, observed):
        raise ValueError("managed snapshot readback mismatch")
    checkpoint("count")
    return {"table": name, "version": pinned, "count": observed.count(),
            "created": not exists, "gate": "PASS"}

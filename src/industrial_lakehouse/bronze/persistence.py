"""Bounded, single-writer Bronze Delta ingestion with replay and conflict checks."""
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable

from industrial_lakehouse.bronze.envelope import BatchError, load_batch

FIELDS = (
    "event_identity", "entity", "source_record_id", "payload_format", "raw_text",
    "_source_system", "_source_uri", "_ingested_at", "_batch_id", "_record_hash",
    "_schema_version", "_pipeline_run_id", "_source_sequence", "_operation",
)
SCHEMA = ", ".join(f"{field} string" for field in FIELDS)


def now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def ingest(spark, manifest_path: Path, table_path: Path, run_id: str, logical_path: str):
    """Returns C3 receipt; caller must verify/commit cursor separately.

    No concurrent writers supported. Entire dev batch is bounded and preflighted.
    Uncertain failures raise; caller records failure without advancing cursor.
    """
    started = now()
    manifest, rows = load_batch(manifest_path)
    if not run_id or not logical_path or Path(logical_path).is_absolute():
        raise BatchError("invalid logical path or run identity")
    path = str(table_path)
    existing = DeltaTable.isDeltaTable(spark, path)
    unique = {}
    for row in rows:
        unique.setdefault(row["event_identity"], row)
    identities = spark.createDataFrame([(key,) for key in unique], 'event_identity string')
    known = {}
    if existing and unique:
        matches = (
            spark.read.format("delta").load(path)
            .join(identities, "event_identity", "inner")
            .select("event_identity", "_record_hash").collect()
        )
        for entry in matches:
            if entry.event_identity in known:
                raise BatchError("duplicate persisted event identity")
            known[entry.event_identity] = entry._record_hash
    conflicts = sum(
        1 for row in rows
        if row["event_identity"] in known
        and known[row["event_identity"]] != row["source_record_hash"]
    )
    receipt = {
        "run_id": run_id, "batch_id": manifest["batch_id"], "stage": "bronze",
        "started_at": started, "input_count": len(rows),
        "inserted_count": 0, "replay_count": 0, "rejected_count": 0,
        "conflict_count": conflicts, "table_path": logical_path,
        "output_version": None, "cursor_before": manifest["cursor_before"],
        "cursor_after": manifest["cursor_after"], "contract_version": "0.2.0",
    }
    if conflicts:
        return dict(receipt, status="FAILED", error_code="IDENTITY_CONFLICT", finished_at=now())
    new = [r for key, r in unique.items() if key not in known]
    values = [
        (r["event_identity"], r["entity"], r["source_record_id"], r["payload_format"],
         r["raw_text"], r["source_system"], r["source_uri"], r["ingested_at"],
         r["batch_id"], r["source_record_hash"], r["schema_version"], run_id,
         r["source_sequence"], r["operation"])
        for r in new
    ]
    if not existing:
        spark.createDataFrame(values, SCHEMA).write.format("delta").mode("errorifexists").save(path)
    elif values:
        (
            DeltaTable.forPath(spark, path).alias("t")
            .merge(spark.createDataFrame(values, SCHEMA).alias("s"),
                   "t.event_identity = s.event_identity")
            .whenNotMatchedInsertAll().execute()
        )
    table = DeltaTable.forPath(spark, path)
    version = table.history(1).select("version").first().version
    if unique:
        verified = (
            spark.read.format("delta").option("versionAsOf", version).load(path)
            .join(identities, "event_identity", "inner")
            .select("event_identity", "_record_hash").collect()
        )
        if len(verified) != len(unique) or {
            r.event_identity: r._record_hash for r in verified
        } != {key: row["source_record_hash"] for key, row in unique.items()}:
            raise BatchError("durable readback mismatch")
    return dict(
        receipt, status="SUCCESS", error_code=None, finished_at=now(),
        inserted_count=len(new), replay_count=len(rows) - len(new), output_version=version,
    )

"""Actual bounded synthetic Sources/Bronze/Silver/Gold stage handlers."""
import json
import os
from pathlib import Path

from industrial_lakehouse.operations.state import atomic_json, advance_cursor, read_state
from industrial_lakehouse.orchestration.execution import artifact_output, TransientStageError

REGISTRY = Path(__file__).resolve().parents[3] / "contracts/registry-v0.2.json"


def sources(directory):
    import psycopg
    from industrial_lakehouse.ingestion.source_transport import transport_snapshots
    from industrial_lakehouse.ingestion.w02_change_batches import anomaly_batches, patch_batch
    # Only connection acquisition before writes is explicitly retryable.
    try:
        connection = psycopg.connect(os.environ["LAKEHOUSE_POSTGRES_DSN"], connect_timeout=10)
    except psycopg.OperationalError:
        raise TransientStageError("source connection unavailable") from None
    with connection:
        manifests = transport_snapshots(directory / "transport", REGISTRY, connection)
    batches = [(entity, path) for entity, path in sorted(manifests.items())]
    batches.append(("equipment", patch_batch(directory / "patches")))
    batches.extend(sorted(anomaly_batches(directory / "anomalies", REGISTRY).items()))
    index = directory / "source-index.json"
    atomic_json(index, {"batches": [{"entity": e, "path": str(p.relative_to(directory))}
                                   for e, p in batches]})
    paths = [index]
    for _, path in batches:
        m = json.loads(path.read_text())
        paths.extend([path, path.parent / m["records_path"]])
    return artifact_output(directory, paths, batches=len(batches))


def bronze(directory):
    from delta.tables import DeltaTable
    from industrial_lakehouse.bronze.persistence import ingest
    from industrial_lakehouse.observability.runner import execute_attempt
    from industrial_lakehouse.spark import create_local_session
    spark = create_local_session(str(directory / "warehouse"))
    table = directory / "bronze-data"
    try:
        batches = json.loads((directory / "source-index.json").read_text())["batches"]
        receipts = []
        for i, item in enumerate(batches):
            entity = item["entity"]
            path = directory / item["path"]
            manifest = json.loads(path.read_text())
            run_id = "batch-" + str(i).zfill(3)
            receipt = directory / "bronze-receipts" / (run_id + ".json")
            state = directory / "states" / (entity + ".json")
            if receipt.exists():
                result = json.loads(receipt.read_text())
                if result["status"] != "SUCCESS" or result["batch_id"] != manifest["batch_id"]:
                    raise ValueError("uncertain prior Bronze attempt; manual reconciliation required")
                # The successful C3 receipt was emitted only after Delta readback.
                spark.read.format("delta").option("versionAsOf", result["output_version"]).load(
                    str(table)).limit(1).collect()
                current = read_state(state)
                if current["cursor"] == manifest["cursor_before"]:
                    advance_cursor(state, receipt, durable_verified=True)
            else:
                result = execute_attempt(
                    run_id=run_id, manifest=manifest,
                    ingest=lambda: ingest(spark, path, table, run_id, "bronze/w04"),
                    receipts_dir=receipt.parent, state_path=state, logical_path="bronze/w04")
                if result["status"] != "SUCCESS":
                    raise ValueError("Bronze attempt failed")
            receipts.append(receipt)
        final = DeltaTable.forPath(spark, str(table)).history(1).first().version
        initial = json.loads(receipts[18].read_text())["output_version"]
        report = directory / "bronze-versions.json"
        atomic_json(report, dict(initial_version=initial, final_version=final))
        return artifact_output(directory, receipts + [report], initial_version=initial,
                               final_version=final)
    finally:
        spark.stop()


def silver(directory):
    from industrial_lakehouse.silver.pipeline import run_silver
    from industrial_lakehouse.spark import create_local_session
    spark = create_local_session(str(directory / "warehouse"))
    try:
        versions = json.loads((directory / "bronze-versions.json").read_text())
        table = directory / "silver-data"
        path = table / "publication.json"
        if not path.exists():
            run_silver(spark, directory / "bronze-data", versions["initial_version"],
                       REGISTRY, table, "silver-initial", observed_at="2025-02-02T03:00:00Z")
        result = run_silver(spark, directory / "bronze-data", versions["final_version"],
                            REGISTRY, table, "silver-incremental",
                            observed_at="2025-02-02T03:00:00Z")
        if sum(result["accepted_counts"].values()) + result["rejected_events"] != result["snapshot_input"]:
            raise ValueError("Silver reconciliation")
        return artifact_output(directory, [path], bronze_version=result["input_bronze_version"],
                               rejected=result["rejected_events"])
    finally:
        spark.stop()


def gold(directory):
    from industrial_lakehouse.gold.pipeline import run_gold
    from industrial_lakehouse.orchestration.dev_reconcile import reconcile_dev
    from industrial_lakehouse.spark import create_local_session
    spark = create_local_session(str(directory / "warehouse"))
    try:
        receipts = [json.loads(p.read_text()) for p in
                    sorted((directory / "bronze-receipts").glob("*.json"))]
        table = directory / "gold-data"
        result = run_gold(spark, directory / "silver-data", REGISTRY, table, receipts,
                          start_date="2025-01-01", end_date="2025-01-30",
                          reference_date="2025-02-01", cutoff="2025-02-01T03:00:00Z",
                          run_id="gold-w04", reconcile=reconcile_dev(receipts))
        return artifact_output(directory, [table / "publication.json"],
                               tables=len(result["products"]) + len(result["dimensional_tables"]))
    finally:
        spark.stop()

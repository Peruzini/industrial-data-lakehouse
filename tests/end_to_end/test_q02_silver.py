"""Real complete dev Sources -> Bronze -> typed Silver -> DataOps."""
from datetime import datetime
import json
import os
from pathlib import Path

from delta.tables import DeltaTable
import pytest
from pyspark.sql import types as T

from industrial_lakehouse.bronze.persistence import ingest
from industrial_lakehouse.ingestion.source_transport import transport_snapshots
from industrial_lakehouse.ingestion.w02_change_batches import anomaly_batches, patch_batch
from industrial_lakehouse.observability.runner import execute_attempt
from industrial_lakehouse.operations.state import read_state
from industrial_lakehouse.silver.pipeline import run_silver
from industrial_lakehouse.simulation.catalog import catalog
from industrial_lakehouse.simulation.silver_changes import equipment_events
from industrial_lakehouse.spark import create_local_session

REGISTRY = Path(__file__).resolve().parents[2] / "contracts/registry-v0.2.json"


@pytest.mark.integration
def test_q02_complete_silver(tmp_path):
    dsn = os.environ.get("TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("local PostgreSQL DSN required; hosted CI provides it")
    import psycopg
    data = catalog()
    expected = {e: len(rows) for e, rows in data.items()}
    with psycopg.connect(dsn) as connection:
        manifests = transport_snapshots(tmp_path / "transport", REGISTRY, connection)
    spark = create_local_session(str(tmp_path / "warehouse"))
    bronze, silver = tmp_path / "bronze", tmp_path / "silver"

    def load(entity, path, run_id):
        m = json.loads(path.read_text())
        r = execute_attempt(
            run_id=run_id, manifest=m,
            ingest=lambda: ingest(spark, path, bronze, run_id, "bronze/w02"),
            receipts_dir=tmp_path / "receipts", state_path=tmp_path / "states" / (entity + ".json"),
            logical_path="bronze/w02")
        assert r["status"] == "SUCCESS", r
        assert read_state(tmp_path / "states" / (entity + ".json"))["cursor"] == m["cursor_after"]
        return r

    def silver_run(version, run_id):
        return run_silver(spark, bronze, version, REGISTRY, silver, run_id,
                          observed_at="2025-02-02T03:00:00Z")

    try:
        bronze_initial = {}
        for entity, path in sorted(manifests.items()):
            result = load(entity, path, "first-" + entity)
            bronze_initial[entity] = result["inserted_count"]
        assert bronze_initial == expected
        first_version = DeltaTable.forPath(spark, str(bronze)).history(1).first().version
        initial = silver_run(first_version, "silver-initial")
        assert initial["accepted_counts"] == expected
        assert initial["rejected_events"] == 0 and initial["affected_assets"] == 20
        assert initial["publication_changed"]
        typed = spark.read.format("delta").load(str(silver / "production_shift"))
        assert typed.schema["produced_tons"].dataType == T.DecimalType(18, 3)
        assert isinstance(typed.schema["shift_start"].dataType, T.TimestampType)
        costs = spark.read.format("delta").load(str(silver / "cost_transaction"))
        assert isinstance(costs.schema["posting_date"].dataType, T.DateType)
        assert costs.schema["amount"].dataType == T.DecimalType(18, 2)

        cdc = load("equipment", patch_batch(tmp_path / "patches"), "equipment-cdc")
        assert (cdc["input_count"], cdc["inserted_count"], cdc["replay_count"]) == (6, 5, 1)
        for entity, path in anomaly_batches(tmp_path / "anomalies", REGISTRY).items():
            load(entity, path, "bad-" + entity)
        next_version = DeltaTable.forPath(spark, str(bronze)).history(1).first().version
        second = silver_run(next_version, "silver-incremental")
        assert second["affected_assets"] == 1 and second["publication_changed"]
        assert second["change_events"] == 5
        assert second["snapshot_input"] == sum(expected.values()) + 5

        asset = equipment_events()[0]["asset_id"]
        history = spark.read.format("delta").load(str(silver / "equipment_history"))
        assert history.count() == 22
        assert history.where("is_current").count() == 20
        rows = history.where(f"asset_id = '{asset}'").orderBy("valid_from").collect()
        assert len(rows) == 3
        assert rows[0].valid_to == rows[1].valid_from
        assert rows[1].valid_to < rows[2].valid_from
        assert rows[2].is_current

        # Independent temporal expectation: active history gap Jan 20-25 UTC.
        start = datetime.fromisoformat("2025-01-20T03:00:00Z")
        end = datetime.fromisoformat("2025-01-25T03:00:00Z")
        clocks = {"telemetry_reading": "event_timestamp", "equipment_shift": "shift_start",
                  "work_order": "opened_at", "failure_event": "occurred_at",
                  "downtime_event": "start_at"}
        gap = {e: sum(r.get("equipment_id") == asset
                      and start <= datetime.fromisoformat(r[k]) < end
                      for r in data[e]) for e, k in clocks.items()}
        assert gap["telemetry_reading"] == 120 and gap["equipment_shift"] == 15
        expected_accepted = dict(expected)
        for e, count in gap.items():
            expected_accepted[e] -= count
        assert second["accepted_counts"] == expected_accepted
        assert second["rejected_events"] == sum(gap.values()) + 5

        q = spark.read.format("delta").load(str(silver / "quarantine"))
        assert q.select("event_identity").distinct().count() == second["rejected_events"]
        reasons = {r.rule_id: r["count"] for r in q.groupBy("rule_id").count().collect()}
        assert reasons["DQ_TEMPORAL_FK:equipment"] == sum(gap.values())
        assert reasons["DQ_MALFORMED_JSON"] == 1
        assert reasons["DQ_NEGATIVE:produced_tons"] == 1
        assert reasons["DQ_SHIFT_BALANCE"] == 1
        assert reasons["DQ_FK:site_id,cost_center_id->cost_center"] == 1
        assert reasons["DQ_FK:equipment_id->equipment"] == 1

        replay = silver_run(next_version, "silver-replay")
        assert replay["affected_assets"] == 0 and not replay["publication_changed"]
        assert replay["tables"] == second["tables"]
        publication = json.loads((silver / "publication.json").read_text())
        assert publication["run_id"] == "silver-incremental"
        assert publication["input_bronze_version"] == next_version

        evidence = {
            "source_entities": len(expected), "source_counts": bronze_initial,
            "initial_bronze_rows": sum(bronze_initial.values()),
            "initial_silver_rows": sum(initial["accepted_counts"].values()),
            "initial_bronze_version": first_version, "final_bronze_version": next_version,
            "cdc_input": cdc["input_count"], "cdc_inserted": cdc["inserted_count"],
            "cdc_replayed": cdc["replay_count"], "affected_assets": second["affected_assets"],
            "history_rows": history.count(), "current_assets": history.where("is_current").count(),
            "final_snapshot_input": second["snapshot_input"],
            "final_silver_rows": sum(second["accepted_counts"].values()),
            "final_accepted_counts": second["accepted_counts"],
            "rejected_events": second["rejected_events"], "reason_counts": reasons,
            "temporal_gap_counts": gap, "published_versions": second["tables"],
            "publication_replay_noop": True, "bronze_receipts": len(
                list((tmp_path / "receipts").glob("*.json"))),
        }
        print("Q02_EVIDENCE=" + json.dumps(evidence, sort_keys=True))
        if os.environ.get("Q02_EVIDENCE"):
            Path(os.environ["Q02_EVIDENCE"]).write_text(json.dumps(evidence, indent=2) + "\n")
        from q03_checks import verify_gold
        gold = verify_gold(spark, tmp_path, REGISTRY, data, asset, start, end,
                           silver, tmp_path / "receipts")
        print("Q03_EVIDENCE=" + json.dumps(gold, sort_keys=True))
        if os.environ.get("Q03_EVIDENCE"):
            Path(os.environ["Q03_EVIDENCE"]).write_text(json.dumps(gold, indent=2) + "\n")
    finally:
        spark.stop()

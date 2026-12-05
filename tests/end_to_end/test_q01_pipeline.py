"""Real local CSV/PostgreSQL/HTTP/JSONL -> Delta -> receipts and cursors."""
import csv
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from threading import Thread
from urllib.parse import parse_qs, urlparse

import pytest

from industrial_lakehouse.bronze.persistence import ingest
from industrial_lakehouse.ingestion.batches import (
    canonical, csv_records, envelope, jsonl_records, postgres_records, rest_records,
    sha, write_snapshot,
)
from industrial_lakehouse.ingestion.change_fixture import change_batch
from industrial_lakehouse.observability.runner import execute_attempt
from industrial_lakehouse.operations.state import read_state
from industrial_lakehouse.simulation.catalog import catalog
from industrial_lakehouse.spark import create_local_session

STAMP = "2025-02-01T03:00:00Z"


@pytest.mark.integration
def test_q01_real_pipeline(tmp_path):
    dsn = os.environ.get("TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("local PostgreSQL DSN required; CI supplies it")
    import psycopg
    data = catalog()
    batches = []

    def context(source, entity):
        return dict(source=source, entity=entity, source_uri=f"demo/{entity}",
                    batch_id=f"B-{source}", stamp=STAMP, schema_version="0.2.0")

    def snapshot(source, entity, rows):
        path = write_snapshot(tmp_path / source, rows, source=source, entity=entity,
                              batch_id=f"B-{source}", stamp=STAMP, cursor_after="complete")
        batches.append((source, path))

    source_csv = tmp_path / "costs.csv"
    with source_csv.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(data["cost_transaction"][0]))
        writer.writeheader()
        writer.writerows(data["cost_transaction"])
    snapshot("S01", "cost_transaction", csv_records(
        source_csv, "transaction_id", **context("S01", "cost_transaction")))

    with psycopg.connect(dsn) as connection:
        with connection.cursor() as cursor:
            cursor.execute("CREATE TEMP TABLE demo_maintenance (record_id text, record jsonb)")
            cursor.executemany("INSERT INTO demo_maintenance VALUES (%s, %s::jsonb)", [
                (r["work_order_id"], canonical(r)) for r in data["work_order"]
            ])
        snapshot("S02", "work_order", postgres_records(
            connection, "work_order_id", **context("S02", "work_order")))

    production = data["production_shift"]

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            params = parse_qs(urlparse(self.path).query)
            start, limit = int(params["cursor"][0]), int(params["limit"][0])
            end = min(start + limit, len(production))
            body = json.dumps({"records": production[start:end],
                               "next_cursor": end if end < len(production) else None}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        snapshot("S03", "production_shift", rest_records(
            f"http://127.0.0.1:{server.server_port}/production",
            "production_id", **context("S03", "production_shift")))
    finally:
        server.shutdown()
        server.server_close()
        thread.join()

    source_jsonl = tmp_path / "telemetry.jsonl"
    source_jsonl.write_text("".join(canonical(r) + "\n" for r in data["telemetry_reading"])
                            + "malformed payload\n", encoding="utf-8")
    snapshot("S04", "telemetry_reading", jsonl_records(
        source_jsonl, "event_id", **context("S04", "telemetry_reading")))
    batches.append(("CDC", change_batch(tmp_path / "CDC")))

    spark = create_local_session(str(tmp_path / "warehouse"))
    table = tmp_path / "bronze"
    receipts = tmp_path / "receipts"
    states = tmp_path / "states"

    def attempt(name, path, run_id):
        manifest = json.loads(path.read_text())
        return execute_attempt(
            run_id=run_id, manifest=manifest,
            ingest=lambda: ingest(spark, path, table, run_id, "bronze/raw"),
            receipts_dir=receipts, state_path=states / f"{name}.json",
            logical_path="bronze/raw",
        )

    try:
        summary = []
        for name, path in batches:
            result = attempt(name, path, f"first-{name}")
            assert result["status"] == "SUCCESS", result
            assert read_state(states / f"{name}.json")["cursor"] == result["cursor_after"]
            summary.append({k: result[k] for k in (
                "batch_id", "input_count", "inserted_count", "replay_count",
                "rejected_count", "conflict_count", "output_version"
            )})
        assert [r["input_count"] for r in summary] == [30, 60, 180, 14401, 4]
        assert sum(r["inserted_count"] for r in summary) == 14674
        assert sum(r["replay_count"] for r in summary) == 1
        before = read_state(states / "S04.json")
        replay = attempt("S04", dict(batches)["S04"], "replay-S04")
        assert replay["status"] == "SUCCESS" and replay["inserted_count"] == 0
        assert replay["replay_count"] == 14401
        assert replay["output_version"] == summary[-1]["output_version"]
        assert read_state(states / "S04.json") == before

        original = data["telemetry_reading"][0]
        modified = dict(original, temperature_c=999.0)
        conflicting = envelope(
            source="S04", entity="telemetry_reading", source_uri="demo/conflict",
            record_id=original["event_id"], raw=canonical(modified), fmt="JSON",
            batch_id="B-conflict", stamp=STAMP, schema_version="0.2.0")
        conflict_path = write_snapshot(
            tmp_path / "conflict", [conflicting], source="S04", entity="telemetry_reading",
            batch_id="B-conflict", stamp=STAMP, cursor_before="complete", cursor_after="next")
        conflict = attempt("S04", conflict_path, "conflict-S04")
        assert conflict["status"] == "FAILED" and conflict["conflict_count"] == 1
        assert read_state(states / "S04.json") == before

        raw = spark.read.format("delta").load(str(table))
        counts = {r["_source_system"]: r["count"] for r in raw.groupBy("_source_system").count().collect()}
        assert counts == {"S01": 30, "S02": 63, "S03": 180, "S04": 14401}
        assert raw.filter("payload_format = 'RAW_TEXT'").select("raw_text").first()[0] == "malformed payload"
        assert raw.filter("_operation = 'DELETE'").count() == 1
        assert len(list(receipts.glob("*.json"))) == 7
        evidence = {
            "batches": summary, "source_counts": counts, "logical_rows": sum(counts.values()),
            "replay_input": replay["input_count"], "replay_inserted": replay["inserted_count"],
            "replay_version_unchanged": True, "conflict_count": conflict["conflict_count"],
            "conflict_cursor_unchanged": True, "receipts": 7,
            "catalog_entity_counts": {k: len(v) for k, v in data.items()},
            "csv_sha256": sha(source_csv.read_bytes()),
            "telemetry_source_sha256": sha(source_jsonl.read_bytes()),
        }
        print("Q01_EVIDENCE=" + json.dumps(evidence, sort_keys=True))
        if os.environ.get("Q01_EVIDENCE"):
            Path(os.environ["Q01_EVIDENCE"]).write_text(json.dumps(evidence, indent=2) + "\n")
    finally:
        spark.stop()

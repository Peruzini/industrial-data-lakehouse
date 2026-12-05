import csv
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from threading import Thread
from urllib.parse import parse_qs, urlparse

import pytest

from industrial_lakehouse.ingestion.batches import (
    canonical, csv_records, jsonl_records, postgres_records, rest_records, sha, write_snapshot,
)
from industrial_lakehouse.simulation.dev_profile import production, telemetry
from industrial_lakehouse.simulation.enterprise import costs, downtime, targets, work_orders

STAMP = "2025-02-01T03:00:00Z"


def ctx(source, entity):
    return dict(source=source, entity=entity, source_uri=f"demo/{entity}",
                batch_id=f"B-{source}", stamp=STAMP)


def test_enterprise_reconciliation():
    shifts = list(downtime())
    assert len(shifts) == 1800
    assert len(list(work_orders())) == 60
    assert len(list(targets())) == len(list(production())) == 180
    assert len(list(costs())) == 30


def test_csv_and_jsonl_manifest(tmp_path):
    csv_path = tmp_path / "cost.csv"
    cost_rows = list(costs())
    with csv_path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(cost_rows[0]))
        writer.writeheader()
        writer.writerows(cost_rows)
    rows = list(csv_records(csv_path, "transaction_id", **ctx("S01", "cost")))
    assert len(rows) == 30
    # CSV null normalization is source-specific and deferred to Silver.
    assert json.loads(rows[0]["raw_text"])["amount"] == "1200.00"
    out = tmp_path / "batch"
    manifest = write_snapshot(out, rows, source="S01", entity="cost", batch_id="B-S01",
                              stamp=STAMP)
    assert json.loads(manifest.read_text())["file_sha256"] == sha(
        (out / "records.jsonl").read_bytes())
    assert write_snapshot(out, rows, source="S01", entity="cost", batch_id="B-S01",
                          stamp=STAMP) == manifest
    path = tmp_path / "iot.jsonl"
    path.write_text(canonical(next(telemetry())) + "\nmalformed\n")
    iot = list(jsonl_records(path, "event_id", **ctx("S04", "telemetry")))
    assert len(iot) == 2 and iot[1]["raw_text"] == "malformed"
    assert iot[1]["payload_format"] == "RAW_TEXT"


def test_real_http_pagination():
    records = list(production())

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            params = parse_qs(urlparse(self.path).query)
            start, limit = int(params["cursor"][0]), int(params["limit"][0])
            end = min(start + limit, len(records))
            body = json.dumps({"records": records[start:end],
                               "next_cursor": end if end < len(records) else None}).encode()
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
        rows = list(rest_records(f"http://127.0.0.1:{server.server_port}/production",
                                 "production_id", **ctx("S03", "production")))
        assert len(rows) == 180
        assert len({r["event_identity"] for r in rows}) == 180
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_real_postgres():
    dsn = os.environ.get("TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("explicit local PostgreSQL fixture DSN required")
    import psycopg
    with psycopg.connect(dsn) as connection:
        with connection.cursor() as cursor:
            cursor.execute("CREATE TEMP TABLE demo_maintenance (record_id text, record jsonb)")
            for row in work_orders():
                cursor.execute("INSERT INTO demo_maintenance VALUES (%s, %s::jsonb)",
                               (row["work_order_id"], canonical(row)))
        rows = list(postgres_records(connection, "work_order_id", **ctx("S02", "maintenance")))
        assert len(rows) == 60
        assert all(r["payload_format"] == "RELATIONAL_JSON" for r in rows)

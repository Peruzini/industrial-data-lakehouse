"""Real local synthetic source transports for the complete dev registry."""
import csv
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from threading import Thread
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.request import urlopen

from industrial_lakehouse.ingestion.batches import canonical, envelope, sha, write_snapshot
from industrial_lakehouse.ingestion.silver_inputs import STAMP
from industrial_lakehouse.simulation.catalog import catalog

NULL = r"\N"


def record_key(row, spec):
    return canonical([row[key] for key in spec["key"]])


def csv_value(value):
    if value is None:
        return NULL
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str) and (value == NULL or value.startswith("\\")):
        return "\\" + value
    return str(value)


def typed_value(value, field):
    if value == NULL:
        return None
    kind = field["type"]
    if kind == "integer":
        return int(value)
    if kind == "double":
        return float(value)
    if kind == "boolean":
        if value not in {"true", "false"}:
            raise ValueError("invalid CSV boolean")
        return value == "true"
    return value[1:] if value.startswith("\\\\") else value


def csv_roundtrip(path: Path, rows, spec):
    columns = [field["name"] for field in spec["fields"]]
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        writer.writerows({k: csv_value(row[k]) for k in columns} for row in rows)
    with path.open("r", encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != columns:
            raise ValueError("unexpected CSV header")
        for row in reader:
            yield {field["name"]: typed_value(row[field["name"]], field)
                   for field in spec["fields"]}


@contextmanager
def production_server(data):
    """Actual loopback HTTP, stable snapshot pagination; synthetic server only."""
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            url = urlparse(self.path)
            name = url.path.removeprefix("/entity/")
            if name not in data:
                self.send_error(404)
                return
            try:
                params = parse_qs(url.query)
                start = int(params["cursor"][0])
                limit = int(params["limit"][0])
                if start < 0 or not 1 <= limit <= 100:
                    raise ValueError
            except (KeyError, ValueError):
                self.send_error(400)
                return
            rows = data[name]
            end = min(start + limit, len(rows))
            body = canonical({"records": rows[start:end],
                              "next_cursor": end if end < len(rows) else None}).encode()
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
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def http_rows(base_url, entity, max_pages=1000):
    cursor = 0
    for _ in range(max_pages):
        query = urlencode({"cursor": cursor, "limit": 100})
        with urlopen(f"{base_url}/entity/{entity}?{query}", timeout=5) as response:
            page = json.load(response)
        yield from page["records"]
        next_cursor = page["next_cursor"]
        if next_cursor is None:
            return
        if type(next_cursor) is not int or next_cursor <= cursor:
            raise ValueError("invalid cursor")
        cursor = next_cursor
    raise ValueError("page limit exceeded")


def transport_snapshots(root: Path, registry_path: Path, connection):
    """Four actual local transports, one immutable C2 batch per entity.

    Dedicated synthetic PostgreSQL connection and new work directory only.
    Caller owns connection lifecycle; no real ERP/IoT/production CDC.
    """
    root.mkdir(parents=True, exist_ok=True)
    raw = root / "sources"
    raw.mkdir(exist_ok=True)
    registry = json.loads(registry_path.read_text(encoding="utf-8"))
    specs = {c["entity"]: c for c in registry["contracts"]}
    data = catalog()
    if specs.keys() != data.keys():
        raise ValueError("registry mismatch")
    snapshots = {name: sorted(rows, key=lambda row: record_key(row, specs[name]))
                 for name, rows in data.items()}
    with connection.cursor() as cursor:
        cursor.execute(
            "CREATE TEMP TABLE IF NOT EXISTS w02_source "
            "(entity text, record_key text, payload jsonb, PRIMARY KEY(entity, record_key))"
        )
        cursor.execute("TRUNCATE w02_source")
        for name, rows in snapshots.items():
            if specs[name]["source"] == "S02":
                cursor.executemany("INSERT INTO w02_source VALUES (%s,%s,%s::jsonb)", [
                    (name, record_key(row, specs[name]), canonical(row)) for row in rows
                ])
    manifests = {}
    http_data = {name: rows for name, rows in snapshots.items()
                 if specs[name]["source"] == "S03"}
    with production_server(http_data) as server:
        for name, spec in sorted(specs.items()):
            source = spec["source"]
            rows = snapshots[name]
            if source == "S01":
                path = raw / f"{name}.csv"
                received = list(csv_roundtrip(path, rows, spec))
                locator = f"fixture/{name}.csv#sha256={sha(path.read_bytes())}"
            elif source == "S02":
                with connection.cursor() as cursor:
                    cursor.execute(
                        "SELECT payload FROM w02_source WHERE entity=%s ORDER BY record_key",
                        (name,),
                    )
                    received = [json.loads(row[0]) if isinstance(row[0], str) else row[0]
                                for row in cursor]
                locator = f"postgres/demo/{name}"
            elif source == "S03":
                received = list(http_rows(server, name))
                locator = f"http/demo/entity/{name}"
            elif source == "S04":
                path = raw / f"{name}.jsonl"
                path.write_text("".join(canonical(row) + "\n" for row in rows), encoding="utf-8")
                received = [json.loads(line) for line in path.read_text().splitlines()]
                locator = f"fixture/{name}.jsonl#sha256={sha(path.read_bytes())}"
            else:
                raise ValueError("unknown source")
            received.sort(key=lambda row: record_key(row, spec))
            if received != rows:
                raise ValueError(f"source reconciliation failed: {name}")
            batch_id = f"W02-{source}-{name}"
            envelopes = [envelope(
                source=source, entity=name, source_uri=locator,
                record_id=record_key(row, spec), raw=canonical(row), fmt="JSON",
                batch_id=batch_id, stamp=STAMP, schema_version="0.2.0",
            ) for row in received]
            manifests[name] = write_snapshot(
                root / "batches" / name, envelopes, source=source, entity=name,
                batch_id=batch_id, stamp=STAMP, cursor_after="snapshot-1",
            )
    return manifests

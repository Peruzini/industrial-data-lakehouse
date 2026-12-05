"""All 19 entity source transports and actual Bronze Delta persistence."""
import json
import os
from pathlib import Path

import pytest

from industrial_lakehouse.bronze.persistence import ingest
from industrial_lakehouse.ingestion.source_transport import transport_snapshots
from industrial_lakehouse.simulation.catalog import catalog
from industrial_lakehouse.spark import create_local_session

REGISTRY = Path(__file__).resolve().parents[2] / "contracts/registry-v0.2.json"


@pytest.mark.integration
def test_all_entity_transport_and_bronze(tmp_path):
    dsn = os.environ.get("TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("local PostgreSQL DSN required")
    import psycopg
    expected = {name: len(rows) for name, rows in catalog().items()}
    with psycopg.connect(dsn) as connection:
        manifests = transport_snapshots(tmp_path / "transport", REGISTRY, connection)
        assert transport_snapshots(tmp_path / "transport", REGISTRY, connection) == manifests
    assert set(manifests) == set(expected)
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        table = tmp_path / "bronze"
        for entity, manifest in manifests.items():
            receipt = ingest(spark, manifest, table, f"R-{entity}", "bronze/w02")
            assert receipt["status"] == "SUCCESS", receipt
            assert receipt["inserted_count"] == expected[entity]
        observed = {r.entity: r["count"] for r in
                    spark.read.format("delta").load(str(table)).groupBy("entity").count().collect()}
        assert observed == expected
        print("W02_D_EVIDENCE=" + json.dumps(
            {"entities": observed, "total": sum(observed.values())}, sort_keys=True))
    finally:
        spark.stop()

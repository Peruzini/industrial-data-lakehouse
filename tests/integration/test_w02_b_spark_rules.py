import json
from pathlib import Path

import pytest

from industrial_lakehouse.silver_quality.spark_rules import classify_rows
from industrial_lakehouse.simulation.catalog import catalog
from industrial_lakehouse.spark import create_local_session


@pytest.mark.integration
def test_spark_row_quality(tmp_path):
    specs = {c["entity"]: c for c in json.loads(
        (Path(__file__).resolve().parents[2] / "contracts/registry-v0.2.json").read_text()
    )["contracts"]}
    data = catalog()
    good = data["production_shift"][0]
    bad = dict(good, produced_tons="-1.000")
    rows = [("1", "production_shift", json.dumps(good)),
            ("2", "production_shift", json.dumps(bad)),
            ("3", "telemetry_reading", "malformed"),
            ("4", "unknown", "{}")]
    spark = create_local_session(str(tmp_path / "warehouse"))
    try:
        frame = spark.createDataFrame(rows, "event_identity string, entity string, raw_text string")
        results = {r.event_identity: r.dq_reasons for r in classify_rows(frame, specs).collect()}
        assert results == {"1": [], "2": ["DQ_NEGATIVE:produced_tons"],
                           "3": ["DQ_MALFORMED_JSON"], "4": ["DQ_UNKNOWN_ENTITY"]}
    finally:
        spark.stop()

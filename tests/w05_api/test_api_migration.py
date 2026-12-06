import ast
import pytest

from industrial_lakehouse.platforms.api_migration import MANIFEST_SHA, SOURCE, payload, validate
from industrial_lakehouse.platforms.api_provision import Blocked


def example():
    rows = []
    for layer, n in (("bronze", 1), ("silver", 21), ("gold", 25)):
        for i in range(n):
            dataset = "t" + str(i)
            rows.append(dict(layer=layer, dataset=dataset, count=1, version=0,
                source_version=3, created=True, gate="PASS",
                table="`workspace`.`industrial_dev`.`q04_migrated_" + layer + "_" + dataset + "`"))
    return dict(gate="PASS", scope="snapshot_migration_not_native_etl",
                manifest_sha256=MANIFEST_SHA, source_preflight_count=47, tables=rows)


def test_contract():
    assert len(validate(example())) == 47
    ast.parse(SOURCE.read_text())
    assert "EXCEPT ALL" in SOURCE.read_text()
    task = payload()["tasks"][0]
    assert task["max_retries"] == 0 and "new_cluster" not in task


def test_incomplete():
    value = example()
    value["tables"].pop()
    with pytest.raises(Blocked):
        validate(value)


def test_wrong_target():
    value = example()
    value["tables"][0]["table"] = "wrong"
    with pytest.raises(Blocked):
        validate(value)


def test_wrong_manifest():
    value = example()
    value["manifest_sha256"] = "wrong"
    with pytest.raises(Blocked):
        validate(value)

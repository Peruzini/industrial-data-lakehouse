import ast

import pytest

from industrial_lakehouse.platforms import managed_delta_sql as m
from industrial_lakehouse.platforms.api_sql_smoke import SOURCE, diagnostic, payload


class Frame:
    def createOrReplaceTempView(self, name):
        self.view = name

    def count(self):
        return 1


class Rows:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


class Spark:
    def __init__(self, exists=False):
        self.exists = exists
        self.queries = []
        self.catalog = self
        self.dropped = []

    def dropTempView(self, view):
        self.dropped.append(view)

    def sql(self, query):
        self.queries.append(query)
        if query.startswith("SHOW"):
            return Rows([{"tableName": "t", "isTemporary": False}] if self.exists else [])
        return Rows([])


def patch(monkeypatch):
    monkeypatch.setattr(m, "version", lambda *_: 0)
    monkeypatch.setattr(m, "read_version", lambda *_: Frame())
    monkeypatch.setattr(m, "equal_rows", lambda *_: True)


def test_sql_create(monkeypatch):
    patch(monkeypatch)
    spark = Spark()
    stages = []
    report = m.publish_sql(spark, ("workspace", "industrial_dev", "t"), Frame(),
                           checkpoint=stages.append)
    assert report["created"] and report["version"] == 0
    assert spark.queries[1].startswith("CREATE TABLE `workspace`.`industrial_dev`.`t` USING DELTA AS SELECT")
    assert len(spark.dropped) == 1
    assert stages == ["exists", "temporary_view", "ctas", "history", "read_version", "equal_rows", "count"]


def test_replay_and_no_overwrite(monkeypatch):
    patch(monkeypatch)
    spark = Spark(True)
    with pytest.raises(ValueError, match="already exists"):
        m.publish_sql(spark, ("workspace", "industrial_dev", "t"), Frame())
    result = m.publish_sql(spark, ("workspace", "industrial_dev", "t"), Frame(), replay=True)
    assert not result["created"] and not any(q.startswith("CREATE") for q in spark.queries)


def test_invalid_identifier():
    with pytest.raises(ValueError):
        m.publish_sql(Spark(), ("workspace", "industrial_dev", "bad;drop"), Frame())


def test_mismatch_blocks(monkeypatch):
    patch(monkeypatch)
    monkeypatch.setattr(m, "equal_rows", lambda *_: False)
    with pytest.raises(ValueError, match="readback mismatch"):
        m.publish_sql(Spark(), ("workspace", "industrial_dev", "t"), Frame())


def test_contract():
    ast.parse(SOURCE.read_text())
    task = payload()["tasks"][0]
    assert task["max_retries"] == 0
    assert not {"new_cluster", "existing_cluster_id"} & task.keys()
    assert diagnostic({"error": "W05_SQL_FAILED_CTAS_RuntimeError [UNSUPPORTED_OPERATION] secret"}) == {
        "phases": ["CTAS"], "codes": ["UNSUPPORTED_OPERATION"]}

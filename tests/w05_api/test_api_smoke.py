import pytest

from industrial_lakehouse.platforms.api_provision import Blocked
from industrial_lakehouse.platforms.api_smoke import TABLE, execute, payload


class Fake:
    def __init__(self, outcome="SUCCESS", bad_table=False):
        self.outcome = outcome
        self.bad_table = bad_table
        self.posts = []
        self.polls = 0

    def call(self, method, path, params=None, payload=None):
        if path.endswith("get-status"):
            return {"object_type": "NOTEBOOK", "language": "PYTHON"}
        if path.endswith("submit"):
            assert method == "POST"
            self.posts.append(payload)
            return {"run_id": 123}
        if path.endswith("runs/get"):
            self.polls += 1
            if self.polls == 1:
                return {"state": {"life_cycle_state": "RUNNING"}}
            return {"state": {"life_cycle_state": "TERMINATED",
                              "result_state": self.outcome},
                    "tasks": [{"task_key": "delta_smoke", "run_id": 456,
                               "state": {"result_state": self.outcome}}]}
        if "/tables/" in path:
            return {"full_name": TABLE, "table_type": "MANAGED",
                    "data_source_format": "PARQUET" if self.bad_table else "DELTA",
                    "columns": [{"name": "id", "type_name": "INT"},
                                {"name": "amount", "type_name": "DECIMAL",
                                 "type_precision": 12, "type_scale": 2},
                                {"name": "operational_date", "type_name": "DATE"},
                                {"name": "note", "type_name": "STRING"}]}
        raise AssertionError(path)


def test_single_serverless_submit():
    p = payload()
    assert p == payload() and len(p["idempotency_token"]) <= 64
    assert len(p["tasks"]) == 1
    task = p["tasks"][0]
    assert not {"existing_cluster_id", "new_cluster", "job_cluster_key"} & task.keys()
    assert task["max_retries"] == 0 and p["timeout_seconds"] == 480
    report = {}
    client = Fake()
    execute(client, report, sleep=lambda _: None)
    assert len(client.posts) == 1 and report["status"] == "PASS"
    assert report["task_run_id"] == 456 and report["table"] == TABLE


@pytest.mark.parametrize("outcome", ["FAILED", "TIMEDOUT", "CANCELED"])
def test_failed_run(outcome):
    with pytest.raises(Blocked, match="DATABRICKS_RUN_NOT_SUCCESS"):
        execute(Fake(outcome), {}, sleep=lambda _: None)


def test_wrong_table():
    with pytest.raises(Blocked, match="DELTA_METADATA_MISMATCH"):
        execute(Fake(bad_table=True), {}, sleep=lambda _: None)


def test_poll_limit():
    with pytest.raises(Blocked, match="POLL_LIMIT"):
        execute(Fake(), {}, sleep=lambda _: None, polls=1)

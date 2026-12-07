import ast
import json

import pytest

from industrial_lakehouse.platforms.api_provision import Blocked
from industrial_lakehouse.platforms.api_smoke_repair import (
    NOTEBOOK, PIN, SOURCE, execute, payload, validate_output,
)


def sample():
    return {"gate": "PASS", "count": 1, "check": "named_delta_smoke",
            "source_commit": PIN, "module_path_verified": True,
            "widget_independent": True, "catalog": "workspace", "schema": "industrial_dev",
            "table": "`workspace`.`industrial_dev`.`w05_smoke_bronze_platform_smoke`",
            "version": 0, "created": True, "scope": "synthetic_noncommercial"}


def test_no_widgets_fixed_root():
    code = SOURCE.read_text()
    ast.parse(code)
    assert "dbutils.widgets" not in code
    assert "/Workspace/Shared/terranova-w05-8c2c596/src" in code
    assert "dbutils.notebook.exit" in code
    task = payload()["tasks"][0]
    assert task["notebook_task"]["notebook_path"] == NOTEBOOK
    assert not {"new_cluster", "existing_cluster_id", "job_cluster_key"} & task.keys()
    assert task["max_retries"] == 0


def test_verified_result():
    assert validate_output({"notebook_output": {"result": json.dumps(sample())}})["version"] == 0


@pytest.mark.parametrize("field,value", [("version", -1), ("count", 2),
    ("module_path_verified", False), ("widget_independent", False),
    ("source_commit", "wrong"), ("table", "wrong")])
def test_mismatched_result(field, value):
    data = sample()
    data[field] = value
    with pytest.raises(Blocked, match="NOTEBOOK_EVIDENCE_MISMATCH"):
        validate_output({"notebook_output": {"result": json.dumps(data)}})


def test_wrong_module_type_blocks_before_write():
    class Fake:
        def call(self, method, path, params=None):
            assert method == "GET"
            return {"object_type": "NOTEBOOK"}
    with pytest.raises(Blocked, match="MODULE_NOT_WORKSPACE_FILE"):
        execute(Fake(), {}, b"source")

import ast
import json

import pytest

from industrial_lakehouse.platforms.api_isolated_sql import (
    SOURCE, payload, safe_error_words, safe_failure, validate_output,
)
from industrial_lakehouse.platforms.api_provision import Blocked


def test_no_module_dependency():
    code = SOURCE.read_text()
    tree = ast.parse(code)
    imports = [n for n in ast.walk(tree) if isinstance(n, (ast.Import, ast.ImportFrom))]
    assert all(isinstance(n, ast.Import) and all(a.name in {"json", "re"} for a in n.names)
               for n in imports)
    assert "dbutils.widgets" not in code
    assert "saveAsTable" not in code
    assert "CREATE TABLE" in code
    assert "VERSION AS OF" in code
    assert "dbutils.notebook.exit" in code


def test_payload():
    data = payload()
    assert data == payload()
    task = data["tasks"][0]
    assert task["max_retries"] == 0
    assert not {"new_cluster", "existing_cluster_id", "job_cluster_key"} & task.keys()


def test_redacted_error():
    out = safe_error_words("ImportError: cannot import name managed_delta_sql from private_user@example.invalid")
    assert "importerror" in out and "cannot import name managed_delta_sql" in out
    assert "private_user" not in out and "example" not in out


def test_failure_contract():
    value = {"phase": "ctas", "error_class": "UNSUPPORTED_OPERATION",
             "exception_class": "AnalysisException", "select_verified": True,
             "error_tags": ["delta", "private-secret"]}
    assert safe_failure(value) == {"phase": "ctas", "error_class": "UNSUPPORTED_OPERATION",
        "exception_class": "AnalysisException", "select_verified": True, "error_tags": ["delta"]}


def test_structured_output():
    value = {"adapter": "ISOLATED_SQL", "gate": "FAIL", "phase": "ctas"}
    assert validate_output({"notebook_output": {"result": json.dumps(value)}}) == value
    with pytest.raises(Blocked, match="MISSING_STRUCTURED_OUTPUT"):
        validate_output({})

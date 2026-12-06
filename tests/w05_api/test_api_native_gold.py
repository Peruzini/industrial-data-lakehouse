import ast
import hashlib
import json

from industrial_lakehouse.platforms.api_gold_bundle import (
    MODULES, PREFIX, build_notebook, bundle_module,
)
from industrial_lakehouse.platforms.api_native_gold import payload


def test_pinned_bundle_deterministic():
    first, digest, sources = build_notebook()
    second, again, metadata = build_notebook()
    assert first == second and digest == again and sources == metadata
    assert len(sources) == len(MODULES) == 17
    tree = ast.parse(first)
    values = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            if isinstance(target, ast.Name) and target.id in {"BUNDLE_JSON", "BUNDLE_SHA"}:
                values[target.id] = ast.literal_eval(node.value)
    assert hashlib.sha256(values["BUNDLE_JSON"].encode()).hexdigest() == values["BUNDLE_SHA"]
    assert list(json.loads(values["BUNDLE_JSON"])) == list(MODULES)


def test_import_namespace():
    code = bundle_module("x", "from industrial_lakehouse.platforms.naming import qualified")
    assert PREFIX + ".platforms.naming" in code
    assert "from industrial_lakehouse" not in code


def test_excludes_local_persistence():
    code = bundle_module("gold_ops.materialize", """
from pyspark.sql import functions as F
from industrial_lakehouse.silver.typed_tables import persist_verified
GRAINS = {}
def pipeline_health(spark, receipts, manifest):
    return receipts
def verify_grain(frame, keys):
    return None
def materialize_gold():
    persist_verified()
""")
    assert "persist_verified" not in code and "materialize_gold" not in code
    assert "def pipeline_health" in code and "def verify_grain" in code


def test_serverless_payload():
    task = payload()["tasks"][0]
    assert task["max_retries"] == 0
    assert not {"new_cluster", "existing_cluster_id", "job_cluster_key"} & task.keys()

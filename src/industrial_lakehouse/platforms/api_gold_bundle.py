"""Build a deterministic standalone notebook from the certified Gold/oracle source."""
import ast
import hashlib
import json
from pathlib import Path
import subprocess

PIN = "8c2c596bc6a466572a6a8d3cec3d67ea414f235f"
PREFIX = "terranova_w05_gold"
TEMPLATE = Path("notebooks/databricks/03_native_gold_api07.py")
MODULES = (
    "platforms.naming", "platforms.managed_delta", "platforms.portable_snapshot",
    "gold_dimensions.model", "gold_dimensions.physical", "gold_commercial.marts",
    "gold_ops.health", "gold_ops.materialize", "gold_reliability.coverage",
    "gold_reliability.marts", "simulation.dev_profile", "simulation.enterprise",
    "simulation.catalog", "simulation.silver_changes", "orchestration.dev_oracle",
    "orchestration.dev_reconcile", "platforms.native_gold",
)


def pinned_source(name):
    path = "src/industrial_lakehouse/" + name.replace(".", "/") + ".py"
    return subprocess.check_output(["git", "show", PIN + ":" + path], text=True)


class Rewrite(ast.NodeTransformer):
    def visit_ImportFrom(self, node):
        if node.module and node.module.startswith("industrial_lakehouse."):
            node.module = PREFIX + node.module.removeprefix("industrial_lakehouse")
        return node


def bundle_module(name, source):
    tree = ast.parse(source)
    if name == "gold_ops.materialize":
        # Only these symbols are imported by native_gold. Exclude local Delta
        # materializer and its dependencies; retain their certified ASTs unchanged.
        keep = {"GRAINS", "pipeline_health", "verify_grain"}
        tree.body = [n for n in tree.body if (
            isinstance(n, ast.ImportFrom) and n.module in
            {"pyspark.sql", "industrial_lakehouse.gold_ops.health"}
            or isinstance(n, ast.FunctionDef) and n.name in keep
            or isinstance(n, ast.Assign) and any(isinstance(t, ast.Name)
                and t.id in keep for t in n.targets))]
    tree = Rewrite().visit(tree)
    return ast.unparse(ast.fix_missing_locations(tree)) + "\n"


def build_notebook():
    raw = {name: pinned_source(name) for name in MODULES}
    bundle = {name: bundle_module(name, code) for name, code in raw.items()}
    metadata = {name: hashlib.sha256(code.encode()).hexdigest() for name, code in raw.items()}
    serialized = json.dumps(bundle, sort_keys=False, separators=(",", ":"))
    digest = hashlib.sha256(serialized.encode()).hexdigest()
    template = TEMPLATE.read_text()
    if template.count("# API07_BUNDLE_PLACEHOLDER") != 1:
        raise ValueError("invalid bundle template")
    replacement = ("BUNDLE_JSON = " + repr(serialized) + "\n"
                   + "BUNDLE_SHA = " + repr(digest) + "\n"
                   + "SOURCE_SHA256 = " + repr(metadata) + "\n")
    source = template.replace("# API07_BUNDLE_PLACEHOLDER", replacement)
    ast.parse(source)
    if len(source.encode()) > 1024 * 1024:
        raise ValueError("bundle size limit")
    return source.encode(), digest, metadata

"""Check the shared native Gold transform against the approved Q03 implementations."""
import ast
from pathlib import Path


def test_native_public_api_surface():
    root = Path(__file__).resolve().parents[2]
    text = (root / "src/industrial_lakehouse/platforms/native_gold.py").read_text()
    tree = ast.parse(text)
    prohibited = {"rdd", "sparkContext", "_jvm", "_jdf", "cache", "persist", "create_local_session"}
    assert not {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)} & prohibited
    assert not any(isinstance(n, ast.ImportFrom) and n.module == "delta.tables" for n in ast.walk(tree))

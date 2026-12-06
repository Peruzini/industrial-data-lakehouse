"""Safe managed table identifiers. Never map UC tables to volume paths."""
import re


def identifier(name):
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", name):
        raise ValueError("invalid SQL identifier")
    return name


def qualified(*parts):
    if not 1 <= len(parts) <= 4:
        raise ValueError("unsupported namespace")
    return ".".join("`" + identifier(part) + "`" for part in parts)


def snapshot_table(layer, dataset, run_key):
    if layer not in {"bronze", "silver", "gold"}:
        raise ValueError("invalid layer")
    # All tables in a dedicated existing dev schema, distinct per release.
    return identifier(f"{identifier(run_key)}_{layer}_{identifier(dataset)}")

"""Bounded, pinned snapshot transfer. Source/target version IDs are independent."""
import hashlib
import json
from pathlib import Path

from industrial_lakehouse.platforms.managed_delta import equal_rows, publish_snapshot, signature
from industrial_lakehouse.platforms.naming import identifier, qualified, snapshot_table


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def inventory(release_root):
    """Read Q04 certified versions, never latest. Caller supplies approved release root."""
    from industrial_lakehouse.orchestration.execution import validate_output
    from industrial_lakehouse.orchestration.receipts import STAGES, verify_receipt
    release_root = Path(release_root)
    release = json.loads((release_root / "released.json").read_text())
    run = release["run_id"]
    if release["gate"] != "PASS":
        raise ValueError("unreleased source")
    prior = None
    for stage in STAGES:
        prior = verify_receipt(release_root, run, stage, prior)
        receipt = json.loads((release_root / run / (stage + ".json")).read_text())
        validate_output(release_root / run, receipt["output"])
    if prior != release["final_receipt_hash"]:
        raise ValueError("release receipt mismatch")
    root = release_root / run
    for relative, checksum in release["artifacts"].items():
        path = (root / relative).resolve()
        if not path.is_relative_to(root.resolve()) or digest(path) != checksum:
            raise ValueError("release artifact mismatch")
    silver = json.loads((root / "silver-data/publication.json").read_text())
    gold = json.loads((root / "gold-data/publication.json").read_text())
    governance = json.loads((root / "governance-report.json").read_text())
    versions = {"bronze/raw": silver["input_bronze_version"]}
    versions.update({"silver/" + n: v for n, v in silver["tables"].items()})
    versions.update({"gold/" + n: item["version"] for n, item in
                     (gold["dimensional_tables"] | gold["products"]).items()})
    if (silver["gate"] != "PASS" or gold["gate"] != "PASS" or governance["gate"] != "PASS"
            or versions != governance["published_versions"] or len(versions) != 47
            or gold["input_bronze_version"] != silver["input_bronze_version"]):
        raise ValueError("invalid release inventory")
    return root, versions, digest(release_root / "released.json")


def export_table(spark, frame, directory, *, layer, name, source_version):
    identifier(name)
    if type(source_version) is not int or source_version < 0:
        raise ValueError("invalid source version")
    snapshot_table(layer, name, "export")
    path = directory / layer / name
    frame.write.mode("errorifexists").parquet(str(path))
    files = sorted(path.glob("*.parquet"))
    if not files:
        raise ValueError("no portable Parquet data")
    observed = spark.read.parquet(str(path))
    if not equal_rows(frame, observed):
        raise ValueError("export readback mismatch")
    return dict(layer=layer, dataset=name, source_version=source_version, count=observed.count(),
                schema=[list(x) for x in signature(frame)],
                files={str(p.relative_to(directory)): digest(p) for p in files})


def export_release(spark, release_root, directory):
    directory = Path(directory)
    root, versions, release_hash = inventory(release_root)
    directory.mkdir(parents=True, exist_ok=False)
    tables = []
    for key, source_version in sorted(versions.items()):
        layer, name = key.split("/")
        path = root / ("bronze-data" if layer == "bronze" else f"{layer}-data/{name}")
        frame = spark.read.format("delta").option("versionAsOf", source_version).load(str(path))
        if frame.count() > 100000:
            raise ValueError("dev transfer limit exceeded")
        tables.append(export_table(spark, frame, directory, layer=layer, name=name,
                                   source_version=source_version))
    # Preserve technical source evidence separately from target operational metadata.
    evidence = directory / "source-evidence"
    evidence.mkdir()
    copies = {}
    for relative in ("silver-data/publication.json", "gold-data/publication.json",
                     "governance-report.json", "lineage-report.json", "monitoring.json"):
        target = evidence / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((root / relative).read_bytes())
        copies[str(target.relative_to(directory))] = digest(target)
    for receipt in sorted((root / "bronze-receipts").glob("*.json")):
        target = evidence / "bronze-receipts" / receipt.name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(receipt.read_bytes())
        copies[str(target.relative_to(directory))] = digest(target)
    manifest = dict(schema_version=1, scope="q04_dev_snapshot", release_hash=release_hash,
                    tables=tables, source_evidence=copies)
    path = directory / "snapshot-manifest.json"
    with path.open("x") as stream:
        json.dump(manifest, stream, sort_keys=True)
    return {"tables": len(tables), "manifest_sha256": digest(path)}


def validate_entry(directory, entry):
    layer, name = entry["layer"], entry["dataset"]
    snapshot_table(layer, name, "import")
    expected = entry["files"]
    if not expected:
        raise ValueError("empty transfer inventory")
    target = directory / layer / name
    actual = {str(p.relative_to(directory)) for p in target.glob("*.parquet")}
    if actual != set(expected):
        raise ValueError("Parquet file inventory mismatch")
    for relative, checksum in expected.items():
        path = (directory / relative).resolve()
        if path.parent != target.resolve() or not path.is_relative_to(directory.resolve()):
            raise ValueError("unsafe transfer path")
        if digest(path) != checksum:
            raise ValueError("Parquet checksum mismatch")


def import_table(spark, directory, spark_root, entry, namespace, run_key, *, replay=False):
    directory = Path(directory)
    validate_entry(directory, entry)
    layer, name = entry["layer"], entry["dataset"]
    paths = [spark_root.rstrip("/") + "/" + relative for relative in sorted(entry["files"])]
    frame = spark.read.parquet(*paths)
    if [list(x) for x in signature(frame)] != entry["schema"] or frame.count() != entry["count"]:
        raise ValueError("portable schema/count mismatch")
    parts = (*namespace, snapshot_table(layer, name, run_key))
    result = publish_snapshot(spark, parts, frame, replay=replay)
    return dict(result, layer=layer, dataset=name, source_version=entry["source_version"])


def import_release(spark, directory, spark_root, namespace, run_key, manifest_sha256, *, replay=False):
    directory = Path(directory)
    qualified(*namespace)
    if not namespace[-1].startswith("industrial_dev"):
        raise ValueError("dedicated industrial_dev schema required")
    path = directory / "snapshot-manifest.json"
    if digest(path) != manifest_sha256:
        raise ValueError("transfer manifest digest mismatch")
    manifest = json.loads(path.read_text())
    entries = manifest["tables"]
    keys = {(x["layer"], x["dataset"]) for x in entries}
    counts = {layer: sum(k[0] == layer for k in keys) for layer in ("bronze", "silver", "gold")}
    if (manifest["schema_version"] != 1 or manifest["scope"] != "q04_dev_snapshot"
            or len(entries) != 47 or len(keys) != 47 or counts != {"bronze": 1, "silver": 21, "gold": 25}):
        raise ValueError("incomplete Q04 snapshot inventory")
    validate_evidence(directory, manifest)
    # Verify all staged files before creating the first target table.
    for entry in entries:
        validate_entry(directory, entry)
    results = [import_table(spark, directory, spark_root, e, namespace, run_key, replay=replay)
               for e in entries]
    return dict(gate="PASS", scope="snapshot_migration_not_native_etl",
                release_hash=manifest["release_hash"], manifest_sha256=manifest_sha256,
                tables=results)


def validate_evidence(directory, manifest):
    files = manifest.get("source_evidence", {})
    required = {"source-evidence/" + name for name in (
        "silver-data/publication.json", "gold-data/publication.json", "governance-report.json",
        "lineage-report.json", "monitoring.json")}
    if not required <= files.keys():
        raise ValueError("missing source evidence")
    for relative, checksum in files.items():
        path = (directory / relative).resolve()
        if not path.is_relative_to((directory / "source-evidence").resolve()) or not path.is_file():
            raise ValueError("unsafe source evidence path")
        if digest(path) != checksum:
            raise ValueError("source evidence checksum mismatch")
    root = directory / "source-evidence"
    silver = json.loads((root / "silver-data/publication.json").read_text())
    gold = json.loads((root / "gold-data/publication.json").read_text())
    governance = json.loads((root / "governance-report.json").read_text())
    versions = {"bronze/raw": silver["input_bronze_version"]}
    versions.update({"silver/" + n: v for n, v in silver["tables"].items()})
    versions.update({"gold/" + n: v["version"] for n, v in
                     (gold["dimensional_tables"] | gold["products"]).items()})
    actual = {e["layer"] + "/" + e["dataset"]: e["source_version"] for e in manifest["tables"]}
    if actual != versions or versions != governance["published_versions"]:
        raise ValueError("source evidence version mismatch")
    receipt_files = {str(p.relative_to(directory)) for p in
                     (root / "bronze-receipts").glob("*.json")}
    if len(receipt_files) != 24 or receipt_files != set(files) - required:
        raise ValueError("source receipt inventory mismatch")
    return root, silver

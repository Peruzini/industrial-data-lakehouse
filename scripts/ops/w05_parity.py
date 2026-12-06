"""Real local managed Delta migration and native Gold parity, not managed cloud."""
import argparse
import json
from pathlib import Path

from industrial_lakehouse.platforms.evidence import verify_package_reports
from industrial_lakehouse.platforms.native_gold import run_native_gold
from industrial_lakehouse.platforms.portable_snapshot import digest, import_release
from industrial_lakehouse.spark import create_local_session


def save(directory, name, report):
    (directory / name).write_text(json.dumps(report, sort_keys=True, indent=2))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("package", type=Path)
    parser.add_argument("evidence", type=Path)
    args = parser.parse_args()
    args.evidence.mkdir(parents=True, exist_ok=True)
    manifest_path = args.package / "snapshot-manifest.json"
    manifest = json.loads(manifest_path.read_text())
    checksum = digest(manifest_path)
    spark = create_local_session(str(args.evidence.parent / "parity-warehouse"))
    try:
        spark.sql("CREATE DATABASE IF NOT EXISTS industrial_dev_w05")
        ns = ("industrial_dev_w05",)
        migration = import_release(spark, args.package, str(args.package), ns, "q04_migrated", checksum)
        save(args.evidence, "migration.json", migration)
        print("W05_MIGRATION=" + json.dumps({"tables": len(migration["tables"]), "gate": migration["gate"]}))
        native = run_native_gold(spark, args.package, ns, "q04_migrated", "q05_native", migration, checksum)
        save(args.evidence, "native-gold.json", native)
        summary = verify_package_reports(manifest, migration, native, manifest_sha256=checksum)
        assert summary["mart_rows"] == 925
        assert summary["migrated"] == 47 and summary["native_gold"] == 25
        summary.update(runtime="local_spark_delta", external_attestation=False,
                       manifest_sha256=checksum)
        save(args.evidence, "summary.json", summary)
        print("W05_LOCAL_EVIDENCE=" + json.dumps(summary, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

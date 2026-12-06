"""Review migration and native Gold results without mistaking reports for attestation."""
from industrial_lakehouse.platforms.controls import assess_migration


def verify_package_reports(manifest, migration, native, *, manifest_sha256):
    entries = {r["layer"] + "/" + r["dataset"]: r for r in manifest["tables"]}
    versions = {k: r["source_version"] for k, r in entries.items()}
    if len(entries) != len(manifest["tables"]) or len(entries) != 47:
        raise ValueError("invalid package inventory")
    assessment = assess_migration(migration, expected_versions=versions,
                                  source_release_hash=manifest["release_hash"])
    if migration["manifest_sha256"] != manifest_sha256:
        raise ValueError("migration manifest mismatch")
    for row in migration["tables"]:
        entry = entries[row["layer"] + "/" + row["dataset"]]
        if row["count"] != entry["count"]:
            raise ValueError("migration count mismatch")
    if (native["gate"] != "PASS" or native["scope"] != "native_gold_from_migrated_silver"
            or native["source_release_hash"] != manifest["release_hash"]
            or native["manifest_sha256"] != manifest_sha256):
        raise ValueError("native result identity mismatch")
    gold = {r["dataset"]: r for r in migration["tables"] if r["layer"] == "gold"}
    if set(native["tables"]) != set(gold) or len(gold) != 25:
        raise ValueError("incomplete native Gold inventory")
    for name, row in native["tables"].items():
        ref = gold[name]
        if (row["gate"] != "PASS" or row["parity"] != "PASS" or row["count"] != ref["count"]
                or row["reference_version"] != ref["version"] or row["table"] == ref["table"]):
            raise ValueError("native parity evidence mismatch")
    return dict(gate="PASS", migrated=assessment["mapped_tables"], native_gold=25,
                mart_rows=native["mart_rows"], scope="report_consistency_only",
                external_attestation=False, native_bronze_silver_certified=False)

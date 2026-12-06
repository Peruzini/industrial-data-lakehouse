import pytest

from industrial_lakehouse.platforms.evidence import verify_package_reports


def test_scope_and_count_guard():
    entries = [dict(layer=layer, dataset=f"t{i}", source_version=2, count=i)
               for layer, n in (("bronze", 1), ("silver", 21), ("gold", 25)) for i in range(n)]
    manifest = {"tables": entries, "release_hash": "a" * 64}
    migrated = [dict(e, table=e["layer"] + e["dataset"], version=0, gate="PASS") for e in entries]
    migration = dict(gate="PASS", scope="snapshot_migration_not_native_etl",
                     release_hash="a" * 64, manifest_sha256="b" * 64, tables=migrated)
    native = dict(gate="PASS", scope="native_gold_from_migrated_silver",
                  source_release_hash="a" * 64, manifest_sha256="b" * 64, mart_rows=0,
                  tables={e["dataset"]: dict(e, table="native" + e["table"],
                                             parity="PASS", reference_version=0)
                          for e in migrated if e["layer"] == "gold"})
    result = verify_package_reports(manifest, migration, native, manifest_sha256="b" * 64)
    assert result["native_gold"] == 25 and not result["external_attestation"]
    native["tables"]["t0"]["count"] = 99
    with pytest.raises(ValueError, match="parity"):
        verify_package_reports(manifest, migration, native, manifest_sha256="b" * 64)

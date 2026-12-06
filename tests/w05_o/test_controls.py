import pytest

from industrial_lakehouse.platforms.controls import authorize_plan, assess_migration, execution_status


def test_no_paid_capacity_or_implicit_approval():
    args = dict(synthetic_only=True, paid_resources=False, operator_confirmed=True)
    good = authorize_plan("databricks", "FREE_EDITION", "SERVERLESS", **args)
    assert good["paid_resources_authorized"] is False
    for changes in ({"paid_resources": True}, {"operator_confirmed": False},
                    {"max_tables": 48}, {"synthetic_only": False}):
        with pytest.raises(ValueError):
            authorize_plan("databricks", "FREE_EDITION", "SERVERLESS", **(args | changes))
    with pytest.raises(ValueError):
        authorize_plan("fabric", "FREE_LICENSE", "TRIAL_CAPACITY", **args)
    assert execution_status(local_ci_pass=True) == "LOCAL_COMPATIBILITY_ONLY"
    assert execution_status(local_ci_pass=True, managed_run_id="unreviewed") == "LOCAL_COMPATIBILITY_ONLY"


def test_mapping_versions_are_independent():
    versions = {"gold/table_" + str(i): 23 for i in range(47)}
    rows = [dict(layer="gold", dataset=key.split("/")[1], table="target_" + str(i),
                 version=0, source_version=23, count=i, gate="PASS")
            for i, key in enumerate(versions)]
    report = dict(gate="PASS", scope="snapshot_migration_not_native_etl",
                  release_hash="a" * 64, manifest_sha256="b" * 64, tables=rows)
    checked = assess_migration(report, expected_versions=versions, source_release_hash="a" * 64)
    assert checked["mapped_tables"] == 47 and not checked["native_etl_certified"]
    with pytest.raises(ValueError, match="incomplete"):
        assess_migration(dict(report, tables=rows[:-1]), expected_versions=versions,
                         source_release_hash="a" * 64)

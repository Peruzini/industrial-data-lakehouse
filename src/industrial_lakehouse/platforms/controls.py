"""Fail-closed free platform policy and evidence status, not a billing API."""
import re

POLICY = {
    "databricks": {"edition": "FREE_EDITION", "compute": "SERVERLESS"},
    "fabric": {"edition": "ACTIVE_TRIAL", "compute": "TRIAL_CAPACITY"},
}


def authorize_plan(platform, edition, compute, *, synthetic_only, paid_resources,
                   operator_confirmed, max_tables=47):
    if platform not in POLICY:
        raise ValueError("unknown platform")
    if {"edition": edition, "compute": compute} != POLICY[platform]:
        raise ValueError("unapproved platform edition or compute")
    if synthetic_only is not True or paid_resources is not False or operator_confirmed is not True:
        raise ValueError("free synthetic scope not confirmed")
    if type(max_tables) is not int or not 1 <= max_tables <= 47:
        raise ValueError("dev table budget exceeded")
    return {"gate": "PASS", "policy_scope": "operator_declared_not_billing_verified",
            "platform": platform, "edition": edition, "compute": compute,
            "max_tables": max_tables, "paid_resources_authorized": False}


def assess_migration(report, *, expected_versions, source_release_hash):
    """Validate independent version mapping; no assertion of external execution authenticity."""
    if report.get("gate") != "PASS" or report.get("scope") != "snapshot_migration_not_native_etl":
        raise ValueError("invalid migration report")
    if report.get("release_hash") != source_release_hash:
        raise ValueError("source release mismatch")
    if not re.fullmatch(r"[0-9a-f]{64}", report.get("manifest_sha256", "")):
        raise ValueError("invalid transfer digest")
    seen, destinations = {}, set()
    for row in report["tables"]:
        key = row["layer"] + "/" + row["dataset"]
        if key in seen or row["table"] in destinations or row["gate"] != "PASS":
            raise ValueError("duplicate or unverified mapping")
        if any(type(row[k]) is not int or row[k] < 0 for k in ("version", "source_version", "count")):
            raise ValueError("invalid version or count")
        seen[key] = row["source_version"]
        destinations.add(row["table"])
    if len(seen) != 47 or seen != expected_versions:
        raise ValueError("incomplete or mismatched version map")
    return {"gate": "PASS", "mapped_tables": len(seen),
            "evidence_scope": "report_consistency_not_platform_attestation",
            "native_etl_certified": False}


def execution_status(*, local_ci_pass, managed_run_id=None, reviewed_external_evidence=False):
    if not local_ci_pass:
        return "LOCAL_GATE_PENDING"
    if not managed_run_id or reviewed_external_evidence is not True:
        return "LOCAL_COMPATIBILITY_ONLY"
    # Human reviewer must verify workspace origin, edition, code revision and output.
    return "MANAGED_EVIDENCE_REVIEWED"

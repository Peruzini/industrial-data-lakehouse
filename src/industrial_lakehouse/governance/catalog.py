"""Declarative ownership, classification and retention; not IAM enforcement."""
DIMENSIONS = ("date", "shift", "site", "area", "process", "equipment", "equipment_type",
              "cost_center", "failure_type", "maintenance_type")
FACTS = ("production", "target_revision", "equipment_shift", "failure", "downtime",
         "work_order", "telemetry", "cost", "budget_revision")
MARTS = ("executive_operations", "production_performance", "equipment_reliability",
         "maintenance_backlog", "operating_costs", "pipeline_health")

POLICY_VERSION = "w04.1"
ROLES = ("data_engineering", "data_steward", "industrial_analytics", "dataops")


def dataset_policy(layer, name, owner, *, restricted=False, retention_days=365):
    if owner not in ROLES or type(retention_days) is not int or retention_days <= 0:
        raise ValueError("invalid governance policy")
    return dict(layer=layer, name=name, owner_role=owner,
                classification="RESTRICTED_SYNTHETIC" if restricted else "INTERNAL_SYNTHETIC",
                retention_days=retention_days, retention_enforced=False,
                access_enforced=False, policy_version=POLICY_VERSION)


def catalog(registry):
    records = []
    entities = [c["entity"] for c in registry["contracts"]]
    if len(entities) != len(set(entities)):
        raise ValueError("duplicate registry entity")
    for entity in sorted(entities):
        records.append(dataset_policy("source", entity, "data_steward", retention_days=90))
    records.append(dataset_policy("bronze", "raw", "data_engineering",
                                  restricted=True, retention_days=365))
    for entity in sorted(entities):
        records.append(dataset_policy("silver", entity, "data_engineering"))
    records.extend([
        dataset_policy("silver", "equipment_history", "data_engineering", retention_days=730),
        dataset_policy("silver", "quarantine", "dataops", restricted=True, retention_days=90),
    ])
    for prefix, names in (("dim_", DIMENSIONS), ("fact_", FACTS), ("mart_", MARTS)):
        for name in names:
            records.append(dataset_policy("gold", prefix + name,
                            "dataops" if name == "pipeline_health" else "industrial_analytics"))
    return sorted(records, key=lambda row: (row["layer"], row["name"]))


def coverage(records, published, layer):
    """Reject an unregistered published table or missing owner."""
    owned = {r["name"] for r in records if r["layer"] == layer and r["owner_role"] in ROLES}
    unknown = set(published) - owned
    if unknown:
        raise ValueError("unregistered published datasets: " + ",".join(sorted(unknown)))
    return {"gate": "PASS", "registered": len(published)}

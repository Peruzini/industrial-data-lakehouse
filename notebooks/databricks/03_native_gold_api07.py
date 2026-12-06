# Databricks notebook source
# MAGIC %md
# MAGIC # TerraNova — Native Gold on Serverless
# MAGIC Generated at deploy from certified source. No workspace module file dependency.
# COMMAND ----------
import hashlib
import json
from pathlib import Path
import re
import sys
import types
from uuid import uuid4

# API07_BUNDLE_PLACEHOLDER
PREFIX = "terranova_w05_gold"
PIN = "8c2c596bc6a466572a6a8d3cec3d67ea414f235f"
MANIFEST_SHA = "5ef6a9d851843ea72be44bd8935f0d999d2b0979f7abd2c3702afb8fa35a3a33"
ROOT = Path("/Volumes/workspace/industrial_dev/w05_transfer/q04-snapshot")
NAMESPACE = ("workspace", "industrial_dev")
OUT = ROOT.parent / "q05_native-gold.json"
phase = "bundle"
current = None
verified = []
result = {"gate": "FAIL", "scope": "native_gold_from_migrated_silver"}

def load_bundle():
    if hashlib.sha256(BUNDLE_JSON.encode()).hexdigest() != BUNDLE_SHA:
        raise ValueError("bundle hash mismatch")
    sources = json.loads(BUNDLE_JSON)
    if set(sources) != set(SOURCE_SHA256):
        raise ValueError("bundle inventory mismatch")
    # Isolated package namespace, never reuse or alter existing Lakehouse imports.
    packages = {PREFIX}
    for name in sources:
        parts = name.split(".")
        packages.update(PREFIX + "." + ".".join(parts[:i]) for i in range(1, len(parts)))
    if any(k == PREFIX or k.startswith(PREFIX + ".") for k in sys.modules):
        raise ValueError("bundle namespace collision")
    for name in sorted(packages, key=lambda k: (k.count("."), k)):
        module = types.ModuleType(name)
        module.__path__ = []
        sys.modules[name] = module
        if "." in name:
            parent, child = name.rsplit(".", 1)
            setattr(sys.modules[parent], child, module)
    for name, code in sources.items():
        full = PREFIX + "." + name
        module = types.ModuleType(full)
        module.__package__ = full.rsplit(".", 1)[0]
        sys.modules[full] = module
        parent, child = full.rsplit(".", 1)
        setattr(sys.modules[parent], child, module)
        exec(compile(code, "<certified:" + name + ">", "exec"), module.__dict__)
    return sys.modules[PREFIX + ".platforms.native_gold"]

try:
    native = load_bundle()
    managed = sys.modules[PREFIX + ".platforms.managed_delta"]
    naming = sys.modules[PREFIX + ".platforms.naming"]
    original_reconcile = native.reconcile_dev
    def reconcile_with_evidence(receipts):
        check = original_reconcile(receipts)
        def reconcile(name, frame):
            outcome = check(name, frame)
            if outcome.get("gate") == "PASS":
                verified.append(name)
            return outcome
        return reconcile
    native.reconcile_dev = reconcile_with_evidence

    def publish_sql(spark, parts, frame, *, replay=False):
        global phase, current
        current = ".".join(parts)
        phase = "target_exists"
        name = naming.qualified(*parts)
        namespace = naming.qualified(*parts[:-1])
        exists = any(r["tableName"] == parts[-1] and not r["isTemporary"]
                     for r in spark.sql("SHOW TABLES IN " + namespace).collect())
        if exists and not replay:
            raise ValueError("target exists")
        if not exists:
            phase = "temporary_view"
            view = "w05_gold_" + uuid4().hex
            frame.createOrReplaceTempView(view)
            try:
                phase = "ctas"
                spark.sql("CREATE TABLE " + name + " USING DELTA AS SELECT * FROM "
                          + naming.qualified(view)).collect()
            finally:
                spark.sql("DROP VIEW IF EXISTS " + naming.qualified(view)).collect()
        phase = "history"
        version = managed.version(spark, name)
        phase = "readback"
        observed = managed.read_version(spark, parts, version)
        if not managed.equal_rows(frame, observed):
            raise ValueError("native readback mismatch")
        return {"table": name, "version": version, "count": observed.count(),
                "created": not exists, "gate": "PASS"}

    native.publish_snapshot = publish_sql
    phase = "migration_evidence"
    migration = json.loads((ROOT.parent / "q04_migrated-migration.json").read_text())
    phase = "native_transform"
    result = native.run_native_gold(spark, ROOT, NAMESPACE, "q04_migrated", "q05_native",
                                    migration, MANIFEST_SHA, replay=True)
    phase = "business_reconciliation"
    if len(result["tables"]) != 25 or result["mart_rows"] != 925 or len(set(verified)) != 6:
        raise ValueError("incomplete native business reconciliation")
    # Independent oracle already checked all six marts; additionally expose selected totals.
    def read(name):
        item = result["tables"][name]
        return managed.read_version(spark, (*NAMESPACE, naming.snapshot_table("gold", name, "q05_native")),
                                    item["version"])
    production = {r["process_id"]: str(r["tons"]) for r in
                  read("mart_executive_operations").groupBy("process_id")
                  .sum("actual_tons").withColumnRenamed("sum(actual_tons)", "tons").collect()}
    cost = read("mart_operating_costs").first()
    incomplete = read("mart_equipment_reliability").where("NOT coverage_complete")
    missing = incomplete.agg({"missing_shifts": "sum"}).first()[0]
    metrics = {"production_by_process": production, "actual_cost": str(cost["actual_cost"]),
               "budget_cost": str(cost["budget_cost"]), "budget_variance": str(cost["budget_variance"]),
               "incomplete_equipment_days": incomplete.count(), "missing_shifts": missing}
    result.update(bundle_sha256=BUNDLE_SHA, source_commit=PIN, oracle_marts=sorted(set(verified)),
                  business_metrics=metrics, phase="complete")
    phase = "report"
    if OUT.exists():
        prior = json.loads(OUT.read_text())
        def stable(report):
            return {name: {k: v for k, v in item.items() if k != "created"}
                    for name, item in report["tables"].items()}
        if (prior.get("gate") != "PASS" or prior.get("bundle_sha256") != BUNDLE_SHA
                or prior.get("manifest_sha256") != MANIFEST_SHA
                or prior.get("source_release_hash") != result["source_release_hash"]
                or stable(prior) != stable(result)):
            raise ValueError("existing native report conflict")
    else:
        with OUT.open("x") as stream:
            json.dump(result, stream, sort_keys=True, indent=2)
except Exception as exc:
    result.update(gate="FAIL", phase=phase, current=current, exception_class=type(exc).__name__)
    for key, method in (("error_condition", "getCondition"), ("sqlstate", "getSqlState")):
        try:
            value = getattr(exc, method)()
            if isinstance(value, str) and re.fullmatch(r"[A-Z0-9_.]{1,100}", value):
                result[key] = value
        except Exception:
            pass

dbutils.notebook.exit(json.dumps(result, sort_keys=True))

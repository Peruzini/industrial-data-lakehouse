# Databricks notebook source
# MAGIC %md
# MAGIC # TerraNova — Certified snapshot migration on Serverless
# MAGIC Standalone Python standard library + Spark SQL. No workspace package imports.
# COMMAND ----------
import hashlib
import json
import re
from pathlib import Path

ROOT = Path("/Volumes/workspace/industrial_dev/w05_transfer/q04-snapshot")
MANIFEST_SHA = "5ef6a9d851843ea72be44bd8935f0d999d2b0979f7abd2c3702afb8fa35a3a33"
NS = "`workspace`.`industrial_dev`"
REPORT = ROOT.parent / "q04_migrated-migration.json"
result = {"gate": "FAIL", "scope": "snapshot_migration_not_native_etl",
          "manifest_sha256": MANIFEST_SHA, "tables": [], "phase": "integrity"}
phase = "integrity"
current = None

def identifier(name):
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", name):
        raise ValueError("invalid identifier")
    return name

def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def verify_file(relative, expected):
    if not isinstance(relative, str) or not re.fullmatch(r"[A-Za-z0-9_.=/-]+", relative):
        raise ValueError("invalid path")
    path = ROOT / relative
    if not path.resolve().is_relative_to(ROOT.resolve()) or not path.is_file():
        raise ValueError("missing file")
    if digest(path) != expected:
        raise ValueError("digest mismatch")

def signature(frame):
    return [[field.name, field.dataType.json()] for field in frame.schema.fields]

def count(query):
    return spark.sql("SELECT COUNT(*) AS n FROM (" + query + ") AS q").collect()[0]["n"]

def empty(query):
    return not spark.sql("SELECT * FROM (" + query + ") AS q LIMIT 1").collect()

def check_data(entry, query):
    if signature(spark.sql(query)) != entry["schema"] or count(query) != entry["count"]:
        raise ValueError("schema or count mismatch")

def source_query(entry):
    layer, dataset = identifier(entry["layer"]), identifier(entry["dataset"])
    path = ROOT / layer / dataset
    actual = {str(p.relative_to(ROOT)) for p in path.glob("*.parquet")}
    if actual != set(entry["files"]):
        raise ValueError("Parquet inventory mismatch")
    return "SELECT * FROM parquet.`" + str(path) + "`"

try:
    path = ROOT / "snapshot-manifest.json"
    if digest(path) != MANIFEST_SHA:
        raise ValueError("manifest mismatch")
    manifest = json.loads(path.read_text())
    entries = manifest["tables"]
    keys = {(e["layer"], e["dataset"]) for e in entries}
    if (manifest["schema_version"] != 1 or manifest["scope"] != "q04_dev_snapshot"
            or len(entries) != 47 or len(keys) != 47
            or {l: sum(k[0] == l for k in keys) for l in ("bronze", "silver", "gold")}
                != {"bronze": 1, "silver": 21, "gold": 25}):
        raise ValueError("inventory mismatch")
    result["release_hash"] = manifest["release_hash"]
    for name, checksum in manifest["source_evidence"].items():
        verify_file(name, checksum)
    versions = {}
    for entry in entries:
        layer, dataset = identifier(entry["layer"]), identifier(entry["dataset"])
        if type(entry["source_version"]) is not int or entry["source_version"] < 0:
            raise ValueError("invalid source version")
        if not entry["files"] or type(entry["count"]) is not int or not 0 <= entry["count"] <= 100000:
            raise ValueError("invalid entry")
        for name, checksum in entry["files"].items():
            if not name.startswith(layer + "/" + dataset + "/") or not name.endswith(".parquet"):
                raise ValueError("invalid parquet path")
            verify_file(name, checksum)
        versions[layer + "/" + dataset] = entry["source_version"]
    governance = json.loads((ROOT / "source-evidence/governance-report.json").read_text())
    if governance["published_versions"] != versions:
        raise ValueError("version inventory mismatch")
    # The transfer gate independently checks all 24 receipts and publication reports.
    phase = "source_preflight"
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    queries = {}
    for entry in entries:
        current = entry["layer"] + "/" + entry["dataset"]
        query = source_query(entry)
        check_data(entry, query)
        queries[current] = query
    result["source_preflight_count"] = len(queries)
    # No target writes until every source passes typed/count validation.
    phase = "target_inventory"
    existing = {r["tableName"] for r in spark.sql("SHOW TABLES IN " + NS).collect()
                if not r["isTemporary"]}
    for entry in entries:
        current = entry["layer"] + "/" + entry["dataset"]
        short = identifier("q04_migrated_" + entry["layer"] + "_" + entry["dataset"])
        target = NS + ".`" + short + "`"
        source = queries[current]
        phase = "ctas"
        created = short not in existing
        if created:
            spark.sql("CREATE TABLE " + target + " USING DELTA AS " + source).collect()
        phase = "history"
        history = spark.sql("DESCRIBE HISTORY " + target + " LIMIT 1").collect()
        if len(history) != 1 or type(history[0]["version"]) is not int or history[0]["version"] < 0:
            raise ValueError("invalid history")
        version = history[0]["version"]
        observed = "SELECT * FROM " + target + " VERSION AS OF " + str(version)
        phase = "readback"
        check_data(entry, observed)
        if not empty(source + " EXCEPT ALL " + observed) or not empty(observed + " EXCEPT ALL " + source):
            raise ValueError("row equality mismatch")
        result["tables"].append({"table": target, "version": version, "count": entry["count"],
            "created": created, "gate": "PASS", "layer": entry["layer"], "dataset": entry["dataset"],
            "source_version": entry["source_version"]})
        print("W05_MIGRATION_VERIFIED=" + current, flush=True)
    phase = "report"
    if len(result["tables"]) != 47:
        raise ValueError("incomplete migration")
    result.update(gate="PASS", phase="complete")
    # Preserve migration contract consumed by Gold. Existing report may be reused
    # only if the immutable mapping matches (created flags differ on replay).
    if REPORT.exists():
        prior = json.loads(REPORT.read_text())
        strip_created = lambda r: [{k:v for k,v in row.items() if k != "created"} for row in r["tables"]]
        if (prior.get("gate") != "PASS" or prior.get("manifest_sha256") != MANIFEST_SHA
                or prior.get("release_hash") != result["release_hash"]
                or strip_created(prior) != strip_created(result)):
            raise ValueError("existing migration report conflict")
    else:
        with REPORT.open("x") as stream:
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

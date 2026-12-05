"""Integrated Silver dev pipeline; bounded reference FK, Spark row/temporal rules."""
import json
from pathlib import Path

from industrial_lakehouse.silver_history.delta_history import EVENT_SCHEMA, TRACKED, reconcile
from industrial_lakehouse.silver_ops.delta_quarantine import record_many
from industrial_lakehouse.silver_ops.publication import publish
from industrial_lakehouse.silver_quality.catalog_gate import classify_catalog
from industrial_lakehouse.silver_quality.rules import type_valid
from industrial_lakehouse.silver_quality.spark_rules import classify_rows
from industrial_lakehouse.silver.temporal import temporal_rejections
from industrial_lakehouse.silver.typed_tables import persist_verified, typed_frame

RULE_VERSION = "w02.1"


def _classify_reference(entries, specs):
    accepted, rejected = classify_catalog(
        {e: [payload for _, payload in items] for e, items in entries.items()}, specs)
    keep = {e: [entries[e][i] for i, _ in rows] for e, rows in accepted.items()}
    reasons = {entries[e][i][0]["event_identity"]: errors
               for (e, i), errors in rejected.items()}
    return keep, reasons


def _events(accepted, changes, specs):
    assets = accepted.get("equipment", [])
    sites = {r["site_id"] for _, r in accepted.get("site", [])}
    types = {f["name"]: f["type"] for f in specs["equipment"]["fields"]}
    rows = [(r["equipment_id"], r["updated_at"], int(r["source_sequence"]), "INSERT",
             json.dumps({k: r[k] for k in TRACKED}, sort_keys=True)) for _, r in assets]
    known = {r["equipment_id"] for _, r in assets}
    for meta in changes:
        patch = json.loads(meta["raw_text"])
        asset, op, values = patch["asset_id"], patch["operation"], patch["values"]
        if (meta["entity"] != "equipment" or meta["_source_system"] != "S02"
                or asset not in known or op != meta["_operation"]
                or type(patch["sequence"]) is not int
                or str(patch["sequence"]) != meta["_source_sequence"]
                or set(values) - set(TRACKED)
                or not type_valid(patch["effective_at"], "timestamp_utc")
                or any(not type_valid(v, types[k]) for k, v in values.items())
                or ("site_id" in values and values["site_id"] not in sites)):
            raise ValueError("invalid equipment patch; fail closed")
        rows.append((asset, patch["effective_at"], patch["sequence"], op,
                     json.dumps(values, sort_keys=True)))
    return rows


def run_silver(spark, bronze_path: Path, bronze_version: int, registry_path: Path,
               root: Path, run_id: str, *, observed_at: str):
    """Single-writer dev publication over a pinned Bronze version.

    Complete snapshot is recomputed for reference FK and typed facts. History
    recomputes only assets whose immutable event digest changed. The checkpoint
    is committed only after verified outputs. No multi-table ACID.
    """
    root.mkdir(parents=True, exist_ok=True)
    specs = {r["entity"]: r for r in json.loads(registry_path.read_text())["contracts"]}
    raw = (spark.read.format("delta").option("versionAsOf", bronze_version)
           .load(str(bronze_path)))
    # Deliberately bounded driver reference gate. Spark row-local and temporal
    # checks are real; distributed dependency fixed point is future work.
    if raw.count() > 100000:
        raise ValueError("dev reference gate row limit exceeded")
    snapshots = raw.where("_operation = 'SNAPSHOT'")
    changes = [r.asDict() for r in raw.where("_operation != 'SNAPSHOT'").collect()]
    metas = {}
    entries = {e: [] for e in specs}
    reasons = {}
    for row in classify_rows(snapshots, specs).collect():
        meta = row.asDict()
        identity = meta["event_identity"]
        metas[identity] = meta
        if meta["dq_reasons"]:
            reasons[identity] = meta["dq_reasons"]
        elif meta["_source_system"] != specs[meta["entity"]]["source"]:
            reasons[identity] = ["DQ_WRONG_SOURCE"]
        else:
            entries[meta["entity"]].append((meta, json.loads(meta["raw_text"])))
    accepted, static = _classify_reference(entries, specs)
    reasons.update(static)
    if not accepted.get("site") or not accepted.get("equipment"):
        raise ValueError("critical reference coverage missing")
    events = _events(accepted, changes, specs)
    # Stable event fingerprint per affected asset, keyed to last published input.
    import hashlib
    by_asset = {}
    for event in events:
        by_asset.setdefault(event[0], set()).add(tuple(event))
    digests = {asset: hashlib.sha256(json.dumps(sorted(items)).encode()).hexdigest()
               for asset, items in by_asset.items()}
    manifest_path = root / "publication.json"
    previous = json.loads(manifest_path.read_text()) if manifest_path.exists() else None
    if previous and previous["input_bronze_version"] > bronze_version:
        raise ValueError("stale Bronze version")
    if previous and set(previous["asset_event_digests"]) - set(digests):
        raise ValueError("source history disappeared")
    affected = [a for a, digest in digests.items() if not previous
                or previous["asset_event_digests"].get(a) != digest]
    history_path = root / "equipment_history"
    event_frame = spark.createDataFrame(events, EVENT_SCHEMA)
    if affected:
        result = reconcile(spark, event_frame, spark.createDataFrame(
            [(a,) for a in affected], "asset_id string"), history_path)
        history_version = result["version"]
    else:
        history_version = previous["tables"]["equipment_history"]
    history = (spark.read.format("delta").option("versionAsOf", history_version)
               .load(str(history_path)))
    temporal = temporal_rejections(spark, accepted, history)
    reasons.update(temporal)
    accepted = {e: [(m, r) for m, r in items if m["event_identity"] not in temporal]
                for e, items in accepted.items()}
    accepted, dependent = _classify_reference(accepted, specs)
    reasons.update(dependent)
    # Quarantine is durable before publication. One record per event/rule.
    qpath = root / "quarantine"
    quarantine_rows = []
    for identity, codes in sorted(reasons.items()):
        meta = metas[identity]
        for code in codes:
            quarantine_rows.append(dict(
                event_identity=identity, rule_id=code, rule_version=RULE_VERSION,
                source=meta["_source_system"], entity=meta["entity"],
                batch_id=meta["_batch_id"], record_hash=meta["_record_hash"],
                bronze_locator=f"bronze/raw:{meta['_batch_id']}:{identity}",
                observed_at=observed_at))
    qversion = record_many(spark, qpath, quarantine_rows)
    # No new reason on a later run: preserve the prior quarantine version.
    tables = {"equipment_history": history_version}
    if qversion is not None:
        tables["quarantine"] = qversion
    elif previous and "quarantine" in previous["tables"]:
        tables["quarantine"] = previous["tables"]["quarantine"]
    counts = {}
    for entity, spec in sorted(specs.items()):
        result = persist_verified(spark, typed_frame(spark, spec, accepted[entity]),
                                  root / entity)
        tables[entity] = result["version"]
        counts[entity] = result["count"]
    input_snapshots = len(metas)
    if sum(counts.values()) + len(reasons) != input_snapshots:
        raise ValueError("Silver snapshot reconciliation failed")
    manifest = dict(
        run_id=run_id, input_bronze_version=bronze_version, gate="PASS", tables=tables,
        asset_event_digests=digests, snapshot_input=input_snapshots,
        accepted_counts=counts, rejected_events=len(reasons),
        rejected_rule_hits=sum(map(len, reasons.values())), change_events=len(changes),
    )
    if previous and previous["input_bronze_version"] == bronze_version:
        # Retry the identical committed input without advancing or rewriting manifest.
        manifest["run_id"] = previous["run_id"]
    changed = publish(manifest_path, manifest, verified=True)
    return dict(manifest, publication_changed=changed, affected_assets=len(affected))

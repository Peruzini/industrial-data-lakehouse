"""Real Airflow local DagRuns, stage subprocesses and operational evidence."""
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import runpy

from industrial_lakehouse.orchestration.receipts import STAGES, verify_receipt


def read(path):
    return json.loads(path.read_text())


def hashes(directory):
    # Stage receipts, attempts, publication manifests, alerts, and actual Delta
    # transaction logs must remain unchanged on same-run replay.
    paths = [directory / (s + ".json") for s in STAGES]
    paths += sorted((directory / "attempts").glob("*.json"))
    paths += sorted((directory / "alerts").glob("*.json"))
    paths += [directory / p for p in ("lineage-report.json", "governance-report.json", "monitoring.json",
                                      "silver-data/publication.json", "gold-data/publication.json")]
    paths += sorted(directory.glob("**/_delta_log/*.json"))
    return {str(p.relative_to(directory)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in paths}


def main():
    dag = runpy.run_path(str(Path(os.environ["GITHUB_WORKSPACE"]) /
                             "dags/industrial_lakehouse_dev.py"))["industrial_lakehouse_dev"]
    root = Path(os.environ["LAKEHOUSE_W04_RUN_ROOT"])
    root.mkdir(parents=True, exist_ok=True)
    directory = root / "q04-main"

    def launch(run_key, day, expected):
        result = dag.test(logical_date=datetime(2026, 1, day, tzinfo=timezone.utc),
                          run_conf={"evidence_run_id": run_key})
        state = str(result.state)
        states = {ti.task_id: str(ti.state) for ti in result.get_task_instances()}
        print("Q04_DAGRUN=" + json.dumps({"run": run_key, "state": state, "tasks": states}))
        assert state == expected, (state, states)
        return states

    # Real retry at sources; later governance failure blocks release.
    os.environ["Q04_BLOCK"] = "1"
    blocked = launch("q04-main", 1, "failed")
    assert blocked["sources"] == "success" and blocked["gold"] == "success"
    assert blocked["governance"] == "failed"
    assert not (directory / "governance-report.json").exists()
    assert not (directory / "lineage-report.json").exists()
    assert not (root / "released.json").exists()
    before = {stage: (directory / (stage + ".json")).read_bytes() for stage in STAGES[:4]}
    initial_attempts = [read(p) for p in (directory / "attempts").glob("*.json")]
    assert sum(a["stage"] == "sources" and a["status"] == "FAIL" and
               a["error_code"] == "TRANSIENT" for a in initial_attempts) == 1
    assert sum(a["stage"] == "governance" and a["status"] == "FAIL" for a in initial_attempts) == 1

    os.environ["Q04_BLOCK"] = "0"
    resumed = launch("q04-main", 2, "success")
    assert set(resumed) == set(STAGES) and set(resumed.values()) == {"success"}
    assert all((directory / (s + ".json")).read_bytes() == raw for s, raw in before.items())
    digest = None
    for stage in STAGES:
        digest = verify_receipt(root, "q04-main", stage, digest)
    release = (root / "released.json").read_bytes()
    assert read(root / "released.json")["final_receipt_hash"] == digest
    silver = read(directory / "silver-data/publication.json")
    gold = read(directory / "gold-data/publication.json")
    governance = read(directory / "governance-report.json")
    lineage = read(directory / "lineage-report.json")
    monitor = read(directory / "monitoring.json")
    assert silver["snapshot_input"] == 18576 and silver["rejected_events"] == 157
    assert sum(silver["accepted_counts"].values()) == 18419
    assert silver["input_bronze_version"] == 23
    assert len(gold["dimensional_tables"]) == 19 and len(gold["products"]) == 6
    assert sum(x["count"] for x in gold["products"].values()) == 925
    assert all(x["gate"] == "PASS" for x in gold["products"].values())
    assert governance["registered"] == 66 and len(governance["published_versions"]) == 47
    assert governance["gate"] == monitor["gate"] == "PASS"
    assert lineage["source_batch_count"] == 24 and lineage["gold_table_count"] == 25
    assert len({n["id"] for n in lineage["nodes"]}) == len(lineage["nodes"])
    assert sum(n["layer"] == "silver" for n in lineage["nodes"]) == 21
    assert sum(n["layer"] == "gold" for n in lineage["nodes"]) == 25
    assert sum(n["layer"] == "metadata" for n in lineage["nodes"]) == 25
    assert monitor["incomplete_equipment_days"] == 5 and monitor["missing_shifts"] == 15
    assert len(monitor["attempts"]) == 8
    assert sorted(a["code"] for a in monitor["alerts"]) == [
        "INCOMPLETE_EXPOSURE", "RECOVERED_STAGE_FAILURE", "RECOVERED_STAGE_FAILURE"]
    assert len(list((directory / "alerts").glob("*.json"))) == 3
    snapshot = hashes(directory)
    replay = launch("q04-main", 3, "success")
    assert set(replay.values()) == {"success"} and hashes(directory) == snapshot
    assert (root / "released.json").read_bytes() == release
    failed = launch("q04-failed", 4, "failed")
    assert failed["sources"] == "failed"
    assert not (root / "q04-failed/bronze.json").exists()
    assert (root / "released.json").read_bytes() == release
    assert hashes(directory) == snapshot
    attempts = [read(p) for p in (directory / "attempts").glob("*.json")]
    assert len(attempts) == 9
    summary = dict(gate="PASS", airflow_dagruns=4, stages=resumed, attempts=len(attempts),
                   recovered_failures=2, bronze_version=23, source_batches=24,
                   silver_accepted=18419, silver_rejected=157, gold_tables=25, marts=6,
                   mart_rows=925, governed_datasets=66, physical_versions=47,
                   lineage_nodes=len(lineage["nodes"]), lineage_edges=len(lineage["edges"]),
                   alerts=len(monitor["alerts"]), replay_unchanged=True,
                   failed_release_preserved=True, verified_files=len(snapshot),
                   blocked_task_states=blocked, failed_task_states=failed)
    print("Q04_EVIDENCE=" + json.dumps(summary, sort_keys=True))
    Path(os.environ["Q04_EVIDENCE"]).write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()

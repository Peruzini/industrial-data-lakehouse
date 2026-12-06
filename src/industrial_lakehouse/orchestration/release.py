"""Final local operational release pointer, only after all seven stages pass."""
import fcntl
import json
from pathlib import Path

from industrial_lakehouse.operations.state import atomic_json
from industrial_lakehouse.orchestration.execution import file_digest, validate_output
from industrial_lakehouse.orchestration.receipts import STAGES, verify_receipt


def promote(root, run_id):
    root = Path(root)
    # Validate run id before resolving any path.
    verify_receipt(root, run_id, "sources")
    directory = root / run_id
    with (root / ".release.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        prior = None
        for stage in STAGES:
            prior = verify_receipt(root, run_id, stage, prior)
            receipt = json.loads((directory / (stage + ".json")).read_text())
            validate_output(directory, receipt["output"])
        manifests = {}
        for relative in ("gold-data/publication.json", "governance-report.json", "monitoring.json"):
            path = directory / relative
            if json.loads(path.read_text()).get("gate") != "PASS":
                raise ValueError("operational release blocked")
            manifests[relative] = file_digest(path)
        manifests["lineage-report.json"] = file_digest(directory / "lineage-report.json")
        result = dict(gate="PASS", run_id=run_id, final_receipt_hash=prior,
                      artifacts=manifests)
        target = root / "released.json"
        if target.exists():
            if json.loads(target.read_text()) == result:
                return False
            raise ValueError("existing release requires explicit promotion policy")
        atomic_json(target, result)
        return True

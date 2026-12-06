"""Single-host stage runner: lock, immutable success receipts, bounded transient retry."""
from datetime import datetime, timezone
import fcntl
import hashlib
import json
from pathlib import Path
import re
from uuid import uuid4

from industrial_lakehouse.operations.state import atomic_json
from industrial_lakehouse.orchestration.receipts import STAGES, verify_receipt


class TransientStageError(RuntimeError):
    """Explicitly classified pre-write failure only."""


def now():
    return datetime.now(timezone.utc).isoformat()


def file_digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def safe_artifact(directory, relative):
    target = (directory / relative).resolve()
    if not target.is_relative_to(directory.resolve()) or not target.is_file():
        raise ValueError("missing or unsafe stage artifact")
    return target


def validate_output(directory, output):
    artifacts = output.get("artifacts", {})
    if not isinstance(artifacts, dict) or not artifacts:
        raise ValueError("stage output requires immutable artifacts")
    for relative, expected in artifacts.items():
        target = safe_artifact(directory, relative)
        if target.parent == directory.resolve() and target.name in {s + ".json" for s in STAGES}:
            raise ValueError("artifact collides with reserved stage receipt")
        if file_digest(target) != expected:
            raise ValueError("stage artifact digest mismatch")


def execute_stage(root, run_id, stage, handler, *, previous_hash=None):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}", run_id) or stage not in STAGES:
        raise ValueError("invalid stage identity")
    directory = Path(root) / run_id
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / ".writer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        index = STAGES.index(stage)
        prior = None
        for name in STAGES[:index]:
            prior = verify_receipt(Path(root), run_id, name, prior)
            receipt = json.loads((directory / (name + ".json")).read_text())
            validate_output(directory, receipt["output"])
        if previous_hash != prior:
            raise ValueError("predecessor mismatch")
        path = directory / (stage + ".json")
        if path.exists():
            digest = verify_receipt(Path(root), run_id, stage, prior)
            validate_output(directory, json.loads(path.read_text())["output"])
            return digest
        attempt_id = uuid4().hex
        started = now()
        event = dict(run_id=run_id, stage=stage, attempt_id=attempt_id, started_at=started)
        attempt = directory / "attempts" / (attempt_id + ".json")
        try:
            output = handler(directory)
            validate_output(directory, output)
        except Exception as exc:
            transient = isinstance(exc, TransientStageError)
            atomic_json(attempt, dict(event, finished_at=now(), status="FAIL",
                                      error_code="TRANSIENT" if transient else "STAGE_FAILED"))
            raise
        finished = now()
        atomic_json(attempt, dict(event, finished_at=finished, status="PASS", error_code=None))
        atomic_json(path, dict(schema_version=1, run_id=run_id, stage=stage, status="PASS",
                               input_receipt_hash=prior, started_at=started, finished_at=finished,
                               output=output))
        return verify_receipt(Path(root), run_id, stage, prior)


def artifact_output(directory, paths, **metadata):
    return dict(metadata, artifacts={str(p.relative_to(directory)): file_digest(p) for p in paths})

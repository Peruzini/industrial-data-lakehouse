import json

import pytest

from industrial_lakehouse.orchestration.execution import (
    artifact_output, execute_stage, TransientStageError,
)


def test_retry_resume_and_tamper(tmp_path):
    def handler(root):
        path = root / "source.json"
        path.write_text("verified")
        return artifact_output(root, [path])

    def transient(root):
        raise TransientStageError("temporary")

    with pytest.raises(TransientStageError):
        execute_stage(tmp_path, "run", "sources", transient)
    assert not (tmp_path / "run/sources.json").exists()
    first = execute_stage(tmp_path, "run", "sources", handler)
    assert execute_stage(tmp_path, "run", "sources", transient) == first
    events = [json.loads(p.read_text()) for p in (tmp_path / "run/attempts").glob("*.json")]
    assert sorted(e["status"] for e in events) == ["FAIL", "PASS"]
    with pytest.raises(ValueError, match="predecessor"):
        execute_stage(tmp_path, "run", "bronze", handler, previous_hash="0" * 64)
    (tmp_path / "run/source.json").write_text("tampered")
    with pytest.raises(ValueError, match="digest"):
        execute_stage(tmp_path, "run", "bronze", handler, previous_hash=first)


def test_reserved_receipt_artifact_rejected(tmp_path):
    def handler(root):
        # A handler must never designate a stage receipt as a data artifact.
        path = root / "governance.json"
        path.write_text("report")
        return artifact_output(root, [path])

    with pytest.raises(ValueError, match="reserved stage receipt"):
        execute_stage(tmp_path, "collision", "sources", handler)
    assert not (tmp_path / "collision/sources.json").exists()

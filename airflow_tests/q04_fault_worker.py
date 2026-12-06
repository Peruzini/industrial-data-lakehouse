"""Test-only fault injection wrapper; production CLI has no fault mode."""
import json
import os
import sys

from industrial_lakehouse.orchestration.cli import main
from industrial_lakehouse.orchestration.execution import TransientStageError


def wrap(run_id, stage, handler):
    def invoke(directory):
        attempts = [json.loads(p.read_text()) for p in (directory / "attempts").glob("*.json")]
        if run_id == "q04-main" and stage == "sources" and not attempts:
            raise TransientStageError("injected pre-write transient")
        if run_id == "q04-main" and stage == "governance" and os.environ.get("Q04_BLOCK") == "1":
            raise ValueError("injected nonretryable governance failure")
        if run_id == "q04-failed" and stage == "sources":
            raise ValueError("injected nonretryable source failure")
        return handler(directory)
    return invoke


if __name__ == "__main__":
    if sys.argv[1:3] != ["-m", "industrial_lakehouse.orchestration.cli"]:
        raise SystemExit("unexpected worker invocation")
    sys.argv = [sys.argv[0], *sys.argv[3:]]
    main(handler_wrapper=wrap)

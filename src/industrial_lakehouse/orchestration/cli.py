"""Stage process boundary. Post-stage adapters are integrated in Q04."""
import argparse
import importlib
from pathlib import Path

from industrial_lakehouse.orchestration import dev_stages
from industrial_lakehouse.orchestration.execution import execute_stage, TransientStageError


def main(handler_wrapper=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--run", required=True)
    parser.add_argument("--stage", required=True)
    parser.add_argument("--previous")
    args = parser.parse_args()
    if args.stage in {"sources", "bronze", "silver", "gold"}:
        handler = getattr(dev_stages, args.stage)
    else:
        # Fail closed until Q04 connects all owned adapters.
        modules = {"governance": "governance.runtime", "lineage": "lineage.runtime",
                   "observe": "monitoring.runtime"}
        handler = importlib.import_module("industrial_lakehouse." + modules[args.stage]).run
    if handler_wrapper is not None:
        handler = handler_wrapper(args.run, args.stage, handler)
    try:
        digest = execute_stage(args.root, args.run, args.stage, handler,
                               previous_hash=args.previous)
        if args.stage == "observe":
            from industrial_lakehouse.orchestration.release import promote
            promote(args.root, args.run)
        print("STAGE_DIGEST=" + digest)
    except TransientStageError:
        raise SystemExit(75) from None
    except Exception as exc:
        print("STAGE_ERROR_TYPE=" + type(exc).__name__)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()

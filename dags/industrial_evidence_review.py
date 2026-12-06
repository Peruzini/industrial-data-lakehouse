"""W04 initial manual evidence-chain DAG; not yet the executing ETL DAG."""
from datetime import datetime, timezone
import os
from pathlib import Path

from airflow.sdk import dag, get_current_context, task

from industrial_lakehouse.orchestration.receipts import STAGES, verify_receipt


@dag(dag_id="industrial_evidence_review", schedule=None,
     start_date=datetime(2025, 1, 1, tzinfo=timezone.utc), catchup=False,
     max_active_runs=1, params={"evidence_run_id": "dev-run"},
     tags=["industrial", "evidence", "dev"])
def evidence_review():
    @task(retries=0)
    def verify_stage(stage: str, previous_hash: str | None) -> str:
        context = get_current_context()
        root = Path(os.environ["LAKEHOUSE_W04_RUN_ROOT"])
        return verify_receipt(root, context["params"]["evidence_run_id"], stage, previous_hash)

    previous = None
    for stage in STAGES:
        previous = verify_stage.override(task_id=stage)(stage, previous)


industrial_evidence_review = evidence_review()

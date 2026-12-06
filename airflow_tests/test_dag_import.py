"""Real Airflow import test, executed in the separate Airflow environment."""
from pathlib import Path
import runpy

from industrial_lakehouse.orchestration.receipts import STAGES


def test_airflow_task_graph():
    path = Path(__file__).resolve().parents[1] / "dags/industrial_evidence_review.py"
    dag = runpy.run_path(str(path))["industrial_evidence_review"]
    assert dag.dag_id == "industrial_evidence_review"
    assert dag.max_active_runs == 1
    assert set(dag.task_ids) == set(STAGES)
    for index, stage in enumerate(STAGES):
        task = dag.get_task(stage)
        assert task.upstream_task_ids == ({STAGES[index - 1]} if index else set())
        assert task.retries == 0

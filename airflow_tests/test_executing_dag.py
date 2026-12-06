from pathlib import Path
import runpy

from industrial_lakehouse.orchestration.receipts import STAGES


def test_executing_dag_graph():
    path = Path(__file__).resolve().parents[1] / "dags/industrial_lakehouse_dev.py"
    dag = runpy.run_path(str(path))["industrial_lakehouse_dev"]
    assert set(dag.task_ids) == set(STAGES)
    for i, stage in enumerate(STAGES):
        task = dag.get_task(stage)
        assert task.upstream_task_ids == ({STAGES[i - 1]} if i else set())
        assert task.retries == 2

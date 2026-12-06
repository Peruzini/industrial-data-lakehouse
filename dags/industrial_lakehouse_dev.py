"""Actual manual DAG invoking isolated stage processes in the Spark environment."""
from datetime import datetime, timedelta, timezone
import os
import re
import subprocess

from airflow.exceptions import AirflowFailException
from airflow.sdk import dag, get_current_context, task

from industrial_lakehouse.orchestration.receipts import STAGES


@dag(dag_id="industrial_lakehouse_dev", schedule=None,
     start_date=datetime(2025, 1, 1, tzinfo=timezone.utc), catchup=False, max_active_runs=1,
     params={"evidence_run_id": "dev-run"}, tags=["industrial", "dev"])
def industrial_pipeline():
    @task(retries=2, retry_delay=timedelta(seconds=10), execution_timeout=timedelta(minutes=20))
    def stage_process(stage: str, previous_hash: str | None) -> str:
        context = get_current_context()
        cmd = [os.environ["LAKEHOUSE_SPARK_PYTHON"], "-m",
               "industrial_lakehouse.orchestration.cli", "--root",
               os.environ["LAKEHOUSE_W04_RUN_ROOT"], "--run",
               context["params"]["evidence_run_id"], "--stage", stage]
        if previous_hash:
            cmd.extend(["--previous", previous_hash])
        try:
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=1100, check=False)
        except (OSError, subprocess.TimeoutExpired):
            raise AirflowFailException("uncertain stage process failure") from None
        if result.returncode == 75:
            raise RuntimeError("classified transient pre-write failure")
        if result.returncode:
            errors = re.findall(r"^STAGE_ERROR_TYPE=([A-Za-z0-9_]+)$", result.stdout, re.MULTILINE)
            code = errors[-1] if errors else "UNKNOWN"
            raise AirflowFailException("stage process failed: " + code)
        matches = re.findall(r"^STAGE_DIGEST=([0-9a-f]{64})$", result.stdout, re.MULTILINE)
        if len(matches) != 1:
            raise AirflowFailException("invalid stage handoff")
        return matches[0]

    prior = None
    for stage in STAGES:
        prior = stage_process.override(task_id=stage)(stage, prior)


industrial_lakehouse_dev = industrial_pipeline()

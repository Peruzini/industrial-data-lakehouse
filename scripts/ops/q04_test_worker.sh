#!/usr/bin/env bash
set -euo pipefail
exec "${LAKEHOUSE_REAL_SPARK_PYTHON:?}" "${GITHUB_WORKSPACE:?}/airflow_tests/q04_fault_worker.py" "$@"

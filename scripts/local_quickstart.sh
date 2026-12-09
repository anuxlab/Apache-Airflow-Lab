#!/usr/bin/env bash
# Local run of the beginner/intermediate layer (no Docker). Usage: ./scripts/local_quickstart.sh [AIRFLOW_VERSION] [PYTHON]
set -euo pipefail
V="${1:-3.4.0}"; PY="${2:-3.11}"
python"$PY" -m venv .venv && source .venv/bin/activate
pip install "apache-airflow==$V" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-$V/constraints-$PY.txt"
pip install pytest "apache-airflow==$V"
export AIRFLOW_HOME="$PWD/.airflow" AIRFLOW__CORE__LOAD_EXAMPLES=False AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" PYTHONPATH="$PWD"
airflow db migrate
pytest tests -v
python -m harness.run_dag_test --dag-id e01_hello_taskflow
AIRLAB_ETL_ROWS=5000 python -m harness.run_dag_test --dag-id e03_etl_orders --logical-date 2025-01-01
python -m harness.bench_parse --dags 50 --tasks 10 --style lean
python -m harness.aggregate results --title "Local run"

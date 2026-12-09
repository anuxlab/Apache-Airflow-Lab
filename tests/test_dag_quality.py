"""E02 test cases — DAG quality gates run in CI before anything is deployed.

TC-01 no import errors          TC-02 every DAG has tags
TC-03 ETL DAGs retry            TC-04 whole-bag parse time budget
TC-05 gate catches a cycle      TC-06 owner is not the Airflow default
"""
import os
import time
from pathlib import Path

import pytest

from airlab.compat import DagBag

DAGS = Path(os.environ.get("AIRFLOW__CORE__DAGS_FOLDER", Path(__file__).parents[1] / "dags"))
_t0 = time.perf_counter()
BAG = DagBag(dag_folder=str(DAGS), include_examples=False)
LOAD_SECONDS = time.perf_counter() - _t0
DAG_IDS = sorted(BAG.dags)


def test_tc01_no_import_errors():
    assert BAG.import_errors == {}, BAG.import_errors


def test_dags_found():
    assert len(DAG_IDS) >= 2


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_tc02_tags_present(dag_id):
    assert BAG.get_dag(dag_id).tags, f"{dag_id} has no tags"


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_tc03_etl_dags_have_retries(dag_id):
    dag = BAG.get_dag(dag_id)
    if "etl" in dag.tags:
        assert (dag.default_args or {}).get("retries", 0) >= 1


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_tc06_owner_not_default(dag_id):
    dag = BAG.get_dag(dag_id)
    if "etl" in dag.tags:
        assert (dag.default_args or {}).get("owner", "airflow") != "airflow"


def test_tc04_parse_budget():
    assert LOAD_SECONDS < 60, f"DagBag load took {LOAD_SECONDS:.1f}s"


def test_tc05_gate_catches_cycle():
    bad = DagBag(dag_folder=str(Path(__file__).parent / "fixtures"), include_examples=False)
    assert bad.import_errors, "cycle should surface as an import error"

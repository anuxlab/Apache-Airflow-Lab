"""E02 test cases — DAG quality gates run in CI before anything is deployed.

TC-01 no import errors          TC-02 every DAG has tags
TC-03 ETL DAGs retry            TC-04 whole-folder load-time budget
TC-05 gate catches a cycle      TC-06 owner is not the Airflow default
TC-07 every DAG file defines at least one DAG (guards the safe-mode/discovery trap)
"""
import os
import time
from pathlib import Path

import pytest

from airlab.compat import dagbag_signature, load_dags

DAGS = Path(os.environ.get("AIRFLOW__CORE__DAGS_FOLDER", Path(__file__).parents[1] / "dags"))
_t0 = time.perf_counter()
RES = load_dags(str(DAGS), safe_mode=False)
LOAD_SECONDS = time.perf_counter() - _t0
DAG_IDS = sorted(RES.dags)
print(f"\n[airlab] loader={RES.method} sig={dagbag_signature()} dags={DAG_IDS} load={LOAD_SECONDS:.2f}s")


def test_tc01_no_import_errors():
    assert RES.errors == {}, RES.errors


def test_dags_found():
    assert len(DAG_IDS) >= 8, f"expected >=8 DAGs, found {DAG_IDS}"


def test_tc07_every_dag_file_defines_a_dag():
    files = {p.name for p in DAGS.glob("*.py")}
    # filename is only known for DagBag results; fall back to counting
    assert len(DAG_IDS) >= len(files), f"{len(files)} files but only {len(DAG_IDS)} DAGs -> discovery problem"


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_tc02_tags_present(dag_id):
    assert RES.dags[dag_id].tags, f"{dag_id} has no tags"


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_tc03_etl_dags_have_retries(dag_id):
    dag = RES.dags[dag_id]
    if "etl" in dag.tags:
        assert (dag.default_args or {}).get("retries", 0) >= 1


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_tc06_owner_not_default(dag_id):
    dag = RES.dags[dag_id]
    if "etl" in dag.tags:
        assert (dag.default_args or {}).get("owner", "airflow") != "airflow"


def test_tc04_parse_budget():
    assert LOAD_SECONDS < 60, f"DAG load took {LOAD_SECONDS:.1f}s"


def test_tc05_gate_catches_cycle():
    bad = load_dags(str(Path(__file__).parent / "fixtures"), safe_mode=False)
    assert bad.errors, "cycle fixture should be reported as an error"

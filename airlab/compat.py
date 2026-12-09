"""Compatibility shims so the same DAG code runs on Airflow 3.x and 2.x.

Design principle: isolate version differences in ONE module instead of
sprinkling try/except across every DAG file.
"""
from __future__ import annotations

try:  # Airflow 3.x
    from airflow.sdk import DAG, Asset, dag, task
except ImportError:  # Airflow 2.x
    from airflow import DAG
    from airflow.datasets import Dataset as Asset
    from airflow.decorators import dag, task

try:
    from airflow.sdk import get_current_context
except ImportError:
    from airflow.operators.python import get_current_context

try:
    from airflow.providers.standard.operators.empty import EmptyOperator
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:
    from airflow.operators.empty import EmptyOperator
    from airflow.operators.bash import BashOperator

try:  # Airflow >= 3.1 moved DagBag
    from airflow.dag_processing.dagbag import DagBag
except ImportError:
    from airflow.models.dagbag import DagBag

try:
    from importlib.metadata import version as _v

    AIRFLOW_VERSION = _v("apache-airflow")
except Exception:  # pragma: no cover
    AIRFLOW_VERSION = "unknown"

AIRFLOW_MAJOR = int(AIRFLOW_VERSION.split(".")[0]) if AIRFLOW_VERSION[0].isdigit() else 0


def make_asset(name: str):
    """Create an Asset (3.x) or Dataset (2.x) with a custom-scheme URI."""
    uri = f"airlab://{name}"
    try:
        return Asset(name=name, uri=uri)  # Airflow 3.x
    except TypeError:
        return Asset(uri)  # Airflow 2.x Dataset(uri)


def current_ds() -> str:
    """Logical date as YYYY-MM-DD, robust across versions."""
    ctx = get_current_context()
    if ctx.get("ds"):
        return str(ctx["ds"])
    return ctx["logical_date"].strftime("%Y-%m-%d")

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

try:  # moved to the task SDK in Airflow 3 (airflow.exceptions version is deprecated)
    from airflow.sdk.exceptions import AirflowFailException
except ImportError:
    from airflow.exceptions import AirflowFailException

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


# ----------------------------------------------------------------------------
# DAG loading that survives DagBag API drift (3.4 removed `include_examples`)
# and Airflow's "safe mode" (skips files lacking the words "airflow" AND "dag").
# ----------------------------------------------------------------------------
import importlib.util
import inspect
import sys
import traceback
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class LoadResult:
    dags: dict = field(default_factory=dict)
    errors: dict = field(default_factory=dict)
    method: str = ""


def dagbag_signature() -> str:
    try:
        return f"{DagBag.__module__}.DagBag{inspect.signature(DagBag.__init__)}"
    except Exception as e:  # noqa: BLE001
        return f"<unavailable: {e}>"


def make_dagbag(folder, safe_mode: bool = False):
    """Build a DagBag passing only the kwargs this Airflow version supports."""
    params = inspect.signature(DagBag.__init__).parameters
    candidates = {"dag_folder": str(folder), "include_examples": False, "safe_mode": safe_mode,
                  "bundle_path": Path(folder), "bundle_name": "airlab", "collect_dags": True}
    return DagBag(**{k: v for k, v in candidates.items() if k in params})


def find_cycle(dag):
    """Return a list of task_ids forming a cycle, or [] (works on any DAG exposing task_dict)."""
    try:
        graph = {tid: set(t.downstream_task_ids) for tid, t in dag.task_dict.items()}
    except Exception:  # noqa: BLE001
        return []
    WHITE, GREY, BLACK = 0, 1, 2
    color, stack = {k: WHITE for k in graph}, []

    def dfs(u):
        color[u] = GREY
        stack.append(u)
        for v in graph.get(u, ()):
            if color.get(v, WHITE) == GREY:
                return stack[stack.index(v):] + [v]
            if color.get(v, WHITE) == WHITE:
                found = dfs(v)
                if found:
                    return found
        stack.pop()
        color[u] = BLACK
        return []

    for node in list(graph):
        if color[node] == WHITE:
            cyc = dfs(node)
            if cyc:
                return cyc
    return []


def _scan_folder(folder) -> tuple[dict, dict]:
    """Fallback loader: import every .py file and collect DAG objects from module globals."""
    dags, errors = {}, {}
    for path in sorted(Path(folder).glob("*.py")):
        if path.name.startswith("_"):
            continue
        name = f"airlab_scan_{path.stem}"
        try:
            spec = importlib.util.spec_from_file_location(name, path)
            mod = importlib.util.module_from_spec(spec)
            sys.modules[name] = mod
            spec.loader.exec_module(mod)
            for obj in vars(mod).values():
                if isinstance(obj, DAG):
                    dags[obj.dag_id] = obj
        except Exception:  # noqa: BLE001
            errors[str(path)] = traceback.format_exc()
    return dags, errors


def load_dags(folder, safe_mode: bool = False) -> LoadResult:
    """Load all DAGs in `folder`. Tries DagBag first, falls back to a module scan.
    Always runs our own cycle check so quality gates do not depend on DagBag internals."""
    res = LoadResult()
    try:
        bag = make_dagbag(folder, safe_mode)
        res.dags, res.errors, res.method = dict(bag.dags), dict(bag.import_errors), "dagbag"
        if not res.dags and not res.errors:
            raise RuntimeError("DagBag returned no DAGs and no errors")
    except Exception as e:  # noqa: BLE001
        res.dags, res.errors = _scan_folder(folder)
        res.method = f"module-scan (DagBag unusable: {type(e).__name__}: {e})"
    for dag_id, d in list(res.dags.items()):
        cyc = find_cycle(d)
        if cyc:
            res.errors[f"{dag_id}(cycle)"] = "dependency cycle: " + " -> ".join(cyc)
    return res

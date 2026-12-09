"""Observe Airflow state straight from the metadata DB (stable across 3.x; CLI JSON shapes are not)."""
from __future__ import annotations

import json
import subprocess
from datetime import datetime

from airlab.logutil import log


def _val(x):
    x = getattr(x, "value", x)
    return str(x).split(".")[-1].lower() if x is not None else ""


def to_dt(x):
    if x is None or isinstance(x, datetime):
        return x
    return datetime.fromisoformat(str(x).replace("Z", "+00:00"))


def _imports():
    from sqlalchemy import select
    from airflow.utils.session import create_session
    from airflow.models.dagrun import DagRun
    from airflow.models.taskinstance import TaskInstance
    from airflow.models.dag import DagModel
    return select, create_session, DagRun, TaskInstance, DagModel


def registered_dag_ids() -> list[str]:
    select, create_session, _, _, DagModel = _imports()
    with create_session() as s:
        return sorted(s.scalars(select(DagModel.dag_id)).all())


def import_errors() -> list[dict]:
    try:
        from airflow.models.errors import ParseImportError
        select, create_session, *_ = _imports()
        with create_session() as s:
            return [{"file": e.filename, "error": (e.stacktrace or "")[-600:]}
                    for e in s.scalars(select(ParseImportError)).all()]
    except Exception as e:  # noqa: BLE001
        return [{"file": "?", "error": f"could not read import errors: {e}"}]


def runs(dag_id: str) -> list[dict]:
    select, create_session, DagRun, *_ = _imports()
    with create_session() as s:
        out = []
        for r in s.scalars(select(DagRun).where(DagRun.dag_id == dag_id)).all():
            out.append({"run_id": r.run_id, "state": _val(r.state), "run_type": _val(r.run_type),
                        "logical_date": getattr(r, "logical_date", None) or getattr(r, "execution_date", None),
                        "start_date": r.start_date, "end_date": r.end_date})
        return out


def tasks(dag_id: str, run_id: str) -> list[dict]:
    select, create_session, _, TI, _ = _imports()
    with create_session() as s:
        q = select(TI).where(TI.dag_id == dag_id, TI.run_id == run_id)
        return [{"task_id": t.task_id, "map_index": getattr(t, "map_index", -1), "state": _val(t.state),
                 "start_date": t.start_date, "end_date": t.end_date,
                 "try_number": getattr(t, "try_number", None)} for t in s.scalars(q).all()]


# ---- CLI fallback (only used if DB access itself fails) ----
def cli_runs(dag_id: str) -> list[dict]:
    for args in (["dags", "list-runs", dag_id], ["dags", "list-runs", "-d", dag_id]):
        p = subprocess.run(["airflow", *args, "-o", "json"], capture_output=True, text=True)
        if p.returncode == 0:
            lines = p.stdout.splitlines()
            for i, line in enumerate(lines):
                if line.lstrip()[:1] in "[{":
                    try:
                        return [{**r, "state": _val(r.get("state"))} for r in json.loads("\n".join(lines[i:]))]
                    except json.JSONDecodeError:
                        pass
        log(f"cli fallback `{' '.join(args)}` rc={p.returncode}: {(p.stderr or p.stdout)[-200:]}", "WARN")
    return []

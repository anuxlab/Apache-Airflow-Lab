"""Run one DAG in-process via dag.test(); exit 0 only if the DagRun succeeded.

Why not just `airflow dags test`? We want an explicit, version-stable exit code.
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timezone

from airlab.compat import DagBag


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dag-id", required=True)
    ap.add_argument("--logical-date", default="2025-01-01")
    ap.add_argument("--dags-folder", default=os.environ.get("AIRFLOW__CORE__DAGS_FOLDER", "dags"))
    a = ap.parse_args()

    bag = DagBag(dag_folder=a.dags_folder, include_examples=False)
    if bag.import_errors:
        for f, err in bag.import_errors.items():
            print(f"IMPORT ERROR {f}:\n{err}", file=sys.stderr)
        return 3
    dag = bag.get_dag(a.dag_id)
    if dag is None:
        print(f"DAG {a.dag_id} not found", file=sys.stderr)
        return 4
    when = datetime.strptime(a.logical_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    try:
        dr = dag.test(logical_date=when)
    except TypeError:  # Airflow < 2.9
        dr = dag.test(execution_date=when)
    state = str(getattr(dr, "state", "unknown"))
    print(f"[airlab] dag={a.dag_id} final_state={state}")
    return 0 if state.endswith("success") else 1


if __name__ == "__main__":
    sys.exit(main())

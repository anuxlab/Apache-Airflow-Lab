"""Run one DAG in-process via dag.test(); exit 0 only if the DagRun succeeded.

Exit codes: 0 success | 1 DagRun failed | 3 import errors | 4 DAG not found | 5 harness crash
"""
from __future__ import annotations

import argparse
import os
import sys
import traceback
from collections import Counter
from datetime import datetime, timezone

from airlab.compat import AIRFLOW_VERSION, dagbag_signature, load_dags
from airlab.logutil import group, log


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dag-id", required=True)
    ap.add_argument("--logical-date", default="2025-01-01")
    ap.add_argument("--dags-folder", default=os.environ.get("AIRFLOW__CORE__DAGS_FOLDER", "dags"))
    a = ap.parse_args()

    log(f"airflow={AIRFLOW_VERSION} dag={a.dag_id} logical_date={a.logical_date} folder={a.dags_folder}")
    try:
        res = load_dags(a.dags_folder, safe_mode=False)
    except Exception:  # noqa: BLE001
        traceback.print_exc()
        return 5
    log(f"loader={res.method}")
    log(f"DagBag signature: {dagbag_signature()}")
    log(f"dags found: {sorted(res.dags)}")
    if a.dag_id not in res.dags:
        for f, err in res.errors.items():
            print(f"IMPORT ERROR {f}:\n{err}", file=sys.stderr)
        log(f"DAG {a.dag_id} not found", "ERROR")
        return 3 if res.errors else 4
    dag = res.dags[a.dag_id]
    when = datetime.strptime(a.logical_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    try:
        try:
            dr = dag.test(logical_date=when)
        except TypeError:  # Airflow < 2.9
            dr = dag.test(execution_date=when)
    except Exception:  # noqa: BLE001
        traceback.print_exc()
        log("dag.test() raised", "ERROR")
        return 5
    state = str(getattr(dr, "state", "unknown")).split(".")[-1].lower()
    with group("task instance states"):
        try:
            tis = dr.get_task_instances()
            counts = Counter(str(getattr(t.state, "value", t.state)) for t in tis)
            log(f"task state counts: {dict(counts)}")
            for t in tis:
                st = str(getattr(t.state, "value", t.state))
                if st != "success" or len(tis) <= 12:
                    log(f"  {t.task_id}[{getattr(t, 'map_index', -1)}] -> {st}")
        except Exception as e:  # noqa: BLE001
            log(f"could not list task instances: {e}", "WARN")
    log(f"dag={a.dag_id} final_state={state}")
    return 0 if state == "success" else 1


if __name__ == "__main__":
    sys.exit(main())

"""E05: DagBag parse-time benchmark over generated DAG files."""
from __future__ import annotations

import argparse
import statistics
import sys
import tempfile
import time
from pathlib import Path

from airlab.bench import write_result
from airlab.compat import DagBag
from airlab.dag_factory import generate


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dags", type=int, required=True)
    ap.add_argument("--tasks", type=int, required=True)
    ap.add_argument("--style", default="lean", choices=["lean", "toplevel_io"])
    ap.add_argument("--loads", type=int, default=3)
    a = ap.parse_args()

    case = f"d{a.dags}-t{a.tasks}-{a.style}"
    with tempfile.TemporaryDirectory() as tmp:
        generate(Path(tmp), a.dags, a.tasks, a.style)
        times, bag = [], None
        for _ in range(a.loads):
            t0 = time.perf_counter()
            bag = DagBag(dag_folder=tmp, include_examples=False, safe_mode=False)
            times.append(time.perf_counter() - t0)
        total_tasks = a.dags * a.tasks
        med = statistics.median(times)
        metrics = {
            "load_seconds_first": times[0], "load_seconds_median": med,
            "load_seconds_max": max(times),
            "dags_loaded": len(bag.dags), "import_errors": len(bag.import_errors),
            "total_tasks": total_tasks,
            "dags_per_sec": a.dags / med, "tasks_per_sec": total_tasks / med,
        }
    ok = metrics["import_errors"] == 0 and metrics["dags_loaded"] == a.dags
    write_result("e05_parse", case, "ok" if ok else "fail", metrics,
                 {"dags": a.dags, "tasks": a.tasks, "style": a.style})
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

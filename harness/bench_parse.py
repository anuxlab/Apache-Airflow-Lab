"""E05: DAG-file parse-time benchmark over generated DAG files."""
from __future__ import annotations

import argparse
import statistics
import sys
import tempfile
import time
import traceback
from pathlib import Path

from airlab.bench import write_result
from airlab.compat import AIRFLOW_VERSION, dagbag_signature, load_dags
from airlab.dag_factory import generate
from airlab.logutil import log


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dags", type=int, required=True)
    ap.add_argument("--tasks", type=int, required=True)
    ap.add_argument("--style", default="lean", choices=["lean", "toplevel_io"])
    ap.add_argument("--loads", type=int, default=3)
    a = ap.parse_args()

    case = f"d{a.dags}-t{a.tasks}-{a.style}"
    log(f"E05 case={case} airflow={AIRFLOW_VERSION}")
    log(f"DagBag signature: {dagbag_signature()}")
    try:
        with tempfile.TemporaryDirectory() as tmp:
            generate(Path(tmp), a.dags, a.tasks, a.style)
            log(f"generated {a.dags} files in {tmp}")
            times, res = [], None
            for n in range(a.loads):
                t0 = time.perf_counter()
                res = load_dags(tmp, safe_mode=False)
                times.append(time.perf_counter() - t0)
                log(f"load {n + 1}/{a.loads}: {times[-1]:.3f}s dags={len(res.dags)} errors={len(res.errors)} via {res.method}")
            med, total_tasks = statistics.median(times), a.dags * a.tasks
            metrics = {"load_seconds_first": times[0], "load_seconds_median": med,
                       "load_seconds_max": max(times), "dags_loaded": len(res.dags),
                       "import_errors": len(res.errors), "total_tasks": total_tasks,
                       "dags_per_sec": a.dags / med, "tasks_per_sec": total_tasks / med,
                       "loader": res.method.split(" ")[0]}
            if res.errors:
                metrics["error"] = str(list(res.errors.items())[:1])[:800]
    except Exception:  # noqa: BLE001
        tb = traceback.format_exc()
        print(tb, file=sys.stderr)
        write_result("e05_parse", case, "error", {"error": tb[-1500:]}, vars(a))
        return 1
    ok = metrics["import_errors"] == 0 and metrics["dags_loaded"] == a.dags
    write_result("e05_parse", case, "ok" if ok else "fail", metrics,
                 {"dags": a.dags, "tasks": a.tasks, "style": a.style})
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

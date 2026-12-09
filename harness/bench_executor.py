"""Scenario harness: start REAL Airflow services, trigger DAGs via CLI, observe, record.

Scenarios: parallel | chain | catchup | asset | resilience
Works for Airflow 3.x (api-server + scheduler + dag-processor) and 2.x (scheduler).
Best-effort on CLI JSON shapes; every raw observation is stored in the result JSON.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import signal
import statistics
import subprocess
import sys
import time
import urllib.request
from datetime import datetime
from pathlib import Path

from airlab.bench import results_dir, write_result
from airlab.compat import AIRFLOW_MAJOR

TERMINAL = {"success", "failed"}


# ---------- helpers ----------
def extract_json(text: str):
    lines = text.splitlines()
    for i, line in enumerate(lines):
        if line.lstrip()[:1] in "[{":
            try:
                return json.loads("\n".join(lines[i:]))
            except json.JSONDecodeError:
                continue
    return None


def cli(args, check=True):
    p = subprocess.run(["airflow", *args], capture_output=True, text=True)
    if check and p.returncode != 0:
        raise RuntimeError(f"airflow {' '.join(args)} rc={p.returncode}\n{p.stdout[-800:]}\n{p.stderr[-800:]}")
    return p


def cli_json(args):
    return extract_json(cli([*args, "-o", "json"]).stdout) or []


def retry(fn, timeout, every=3.0, what="operation"):
    end, last = time.time() + timeout, None
    while time.time() < end:
        try:
            return fn()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(every)
    raise TimeoutError(f"{what} timed out: {last}")


def ts(s):
    if not s:
        return None
    return datetime.fromisoformat(str(s).replace("Z", "+00:00"))


def state_of(d):
    return str(d.get("state", "")).split(".")[-1].lower()


class Stack:
    def __init__(self, logdir: Path):
        self.procs, self.logdir = [], logdir
        logdir.mkdir(parents=True, exist_ok=True)

    def start(self, name, cmd):
        f = open(self.logdir / f"{name}.log", "w")
        p = subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, start_new_session=True)
        self.procs.append((name, p))
        print(f"[stack] started {name} pid={p.pid}")

    def stop(self):
        for _, p in self.procs:
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        time.sleep(3)
        for _, p in self.procs:
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def wait_api(timeout=120):
    def ping():
        for path in ("/api/v2/monitor/health", "/health"):
            try:
                with urllib.request.urlopen(f"http://localhost:8080{path}", timeout=3) as r:
                    if r.status == 200:
                        return True
            except Exception:  # noqa: BLE001
                pass
        raise RuntimeError("api not ready")
    retry(ping, timeout, 2, "api-server health")


def start_stack(a, stack: Stack):
    if AIRFLOW_MAJOR >= 3:
        stack.start("api-server", ["airflow", "api-server", "--port", "8080"])
        stack.start("dag-processor", ["airflow", "dag-processor"])
    stack.start("scheduler", ["airflow", "scheduler"])
    if "Celery" in os.environ.get("AIRFLOW__CORE__EXECUTOR", ""):
        for i in range(a.celery_workers):
            stack.start(f"worker{i}", ["airflow", "celery", "worker", "--concurrency",
                                       str(a.celery_concurrency), "-H", f"w{i}@%h"])
    if AIRFLOW_MAJOR >= 3:
        wait_api()


def trigger(dag_id, timeout):
    retry(lambda: cli(["dags", "unpause", dag_id]), timeout, 3, f"unpause {dag_id}")
    run_id = f"airlab_{int(time.time()*1000)}"
    retry(lambda: cli(["dags", "trigger", dag_id, "--run-id", run_id]), timeout, 3, f"trigger {dag_id}")
    return run_id


def get_runs(dag_id):
    try:
        return cli_json(["dags", "list-runs", "-d", dag_id])
    except Exception:  # noqa: BLE001
        return []


def wait_run(dag_id, run_id, timeout):
    end = time.time() + timeout
    while time.time() < end:
        for r in get_runs(dag_id):
            if (run_id is None or r.get("run_id") == run_id) and state_of(r) in TERMINAL:
                return r
        time.sleep(2)
    raise TimeoutError(f"run of {dag_id} did not finish in {timeout}s")


def task_rows(dag_id, run_id):
    try:
        return cli_json(["tasks", "states-for-dag-run", dag_id, run_id])
    except Exception:  # noqa: BLE001
        return []


def peak_concurrency(rows):
    ev = []
    for r in rows:
        s, e = ts(r.get("start_date")), ts(r.get("end_date"))
        if s and e:
            ev += [(s, 1), (e, -1)]
    cur = peak = 0
    for _, d in sorted(ev, key=lambda x: (x[0], x[1])):
        cur += d
        peak = max(peak, cur)
    return peak


def durations(rows):
    out = []
    for r in rows:
        s, e = ts(r.get("start_date")), ts(r.get("end_date"))
        if s and e:
            out.append((s, e))
    return out


# ---------- scenarios ----------
def sc_parallel(a):
    t0 = time.perf_counter()
    run_id = trigger(a.dag_id, a.timeout)
    run = wait_run(a.dag_id, run_id, a.timeout)
    wall = time.perf_counter() - t0
    rows = task_rows(a.dag_id, run_id)
    spans = durations(rows)
    dr = (ts(run.get("end_date")) - ts(run.get("start_date"))).total_seconds() if run.get("end_date") and run.get("start_date") else wall
    ideal = math.ceil(a.tasks / a.parallelism) * a.sleep
    m = {"run_state": state_of(run), "wall_seconds": wall, "dagrun_seconds": dr, "ideal_seconds": ideal,
         "efficiency": ideal / dr if dr else 0, "peak_concurrency": peak_concurrency(rows),
         "tasks_success": sum(1 for r in rows if state_of(r) == "success"), "tasks_total": a.tasks}
    if spans:
        m["overhead_per_task_seconds"] = statistics.mean((e - s).total_seconds() for s, e in spans) - a.sleep
    ok = m["run_state"] == "success" and m["tasks_success"] == a.tasks
    return ok, m


def sc_chain(a):
    run_id = trigger(a.dag_id, a.timeout)
    run = wait_run(a.dag_id, run_id, a.timeout)
    rows = sorted(durations(task_rows(a.dag_id, run_id)))
    gaps = [max(0.0, (rows[i + 1][0] - rows[i][1]).total_seconds()) for i in range(len(rows) - 1)]
    dr = (ts(run["end_date"]) - ts(run["start_date"])).total_seconds() if run.get("end_date") else 0
    m = {"run_state": state_of(run), "dagrun_seconds": dr, "hops": a.tasks,
         "seconds_per_hop": dr / a.tasks if a.tasks else 0}
    if gaps:
        m.update(mean_gap_seconds=statistics.mean(gaps), median_gap_seconds=statistics.median(gaps),
                 p95_gap_seconds=sorted(gaps)[int(0.95 * (len(gaps) - 1))], max_gap_seconds=max(gaps))
    return m["run_state"] == "success", m


def sc_asset(a):
    t0 = time.perf_counter()
    retry(lambda: cli(["dags", "unpause", "e07_asset_consumer"]), a.timeout, 3, "unpause consumer")
    run_id = trigger("e07_asset_producer", a.timeout)
    wait_run("e07_asset_producer", run_id, a.timeout)
    t_prod = time.perf_counter() - t0
    run = wait_run("e07_asset_consumer", None, a.timeout)
    m = {"producer_seconds": t_prod, "producer_to_consumer_seconds": time.perf_counter() - t0,
         "consumer_state": state_of(run), "consumer_run_type": str(run.get("run_type", "?")),
         "runs_observed": len(get_runs("e07_asset_consumer"))}
    return m["consumer_state"] == "success", m


def sc_catchup(a):
    dag_id = "e07_catchup_demo"
    retry(lambda: cli(["dags", "unpause", dag_id]), a.timeout, 3, "unpause")
    end, last_n, stable_since = time.time() + a.timeout, -1, time.time()
    while time.time() < end:
        runs = get_runs(dag_id)
        done = all(state_of(r) in TERMINAL for r in runs) and runs
        if len(runs) != last_n:
            last_n, stable_since = len(runs), time.time()
        if done and time.time() - stable_since > 20:
            break
        time.sleep(3)
    runs = get_runs(dag_id)
    logical = sorted(str(r.get("logical_date") or r.get("execution_date")) for r in runs)
    log = Path(os.environ.get("AIRLAB_DATA_DIR", "/tmp/airlab-data")) / "e07_catchup.log"
    stamped = sorted(set(log.read_text().split())) if log.exists() else []
    ok = bool(runs) and all(state_of(r) == "success" for r in runs) and len(stamped) == len(runs)
    return ok, {"runs_observed": len(runs), "runs_success": sum(state_of(r) == "success" for r in runs),
                "distinct_ds_stamped": len(stamped), "logical_dates": logical, "ds_stamped": stamped}


def sc_resilience(a):
    run_id = trigger(a.dag_id, a.timeout)
    run = wait_run(a.dag_id, run_id, a.timeout)
    states = {r.get("task_id"): state_of(r) for r in task_rows(a.dag_id, run_id)}
    expected = dict(x.split("=") for x in a.expect)
    mism = {k: (v, states.get(k)) for k, v in expected.items() if states.get(k) != v}
    data = Path(os.environ.get("AIRLAB_DATA_DIR", "/tmp/airlab-data"))
    attempts = (data / "e08_attempts.log").read_text().split() if (data / "e08_attempts.log").exists() else []
    cb = (data / "e08_callback.log").exists()
    m = {"run_state": state_of(run), "task_states": states, "mismatches": mism,
         "flaky_attempts": len(attempts), "failure_callback_fired": cb}
    return (not mism) and len(attempts) == 3 and cb, m


SCENARIOS = {"parallel": sc_parallel, "chain": sc_chain, "asset": sc_asset,
             "catchup": sc_catchup, "resilience": sc_resilience}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", choices=SCENARIOS)
    ap.add_argument("--experiment", required=True)
    ap.add_argument("--case", required=True)
    ap.add_argument("--dag-id", default="")
    ap.add_argument("--tasks", type=int, default=16)
    ap.add_argument("--sleep", type=float, default=5)
    ap.add_argument("--parallelism", type=int, default=16)
    ap.add_argument("--timeout", type=int, default=900)
    ap.add_argument("--celery-workers", type=int, default=1)
    ap.add_argument("--celery-concurrency", type=int, default=4)
    ap.add_argument("--expect", action="append", default=[], help="task=state (resilience)")
    ap.add_argument("--param", action="append", default=[])
    a = ap.parse_args()
    params = dict(p.split("=", 1) for p in a.param)
    logdir = results_dir() / "logs" / a.case
    stack = Stack(logdir)
    status, metrics = "error", {}
    try:
        start_stack(a, stack)
        ok, metrics = SCENARIOS[a.scenario](a)
        status = "ok" if ok else "fail"
    except TimeoutError as e:
        status, metrics = "timeout", {"error": str(e)}
    except Exception as e:  # noqa: BLE001
        status, metrics = "error", {"error": str(e)[:1500]}
    finally:
        stack.stop()
        for d in (Path(os.environ.get("AIRFLOW_HOME", ".")) / "logs",):
            if d.exists():
                shutil.copytree(d, logdir / "airflow-task-logs", dirs_exist_ok=True)
    write_result(a.experiment, a.case, status, metrics, {**params, "scenario": a.scenario,
                 "parallelism": a.parallelism, "tasks": a.tasks, "sleep": a.sleep})
    print(json.dumps(metrics, indent=2, default=str)[:3000])
    return 0 if status == "ok" else 1


if __name__ == "__main__":
    sys.exit(main())

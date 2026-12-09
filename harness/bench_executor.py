"""Scenario harness: start REAL Airflow services, trigger DAGs, observe via the metadata DB, record.

Scenarios: parallel | chain | catchup | asset | resilience
Airflow 3.x: api-server + dag-processor + scheduler (+ celery workers). Airflow 2.x: scheduler.

Debuggability features
  * every line is timestamped + flushed; a heartbeat prints run/task state every 15s
  * fails EARLY (default 150s) if a DAG never gets registered, printing which DAG ids ARE
    registered, DB import errors and the dag-processor log tail (instead of a silent 10-min timeout)
  * on any failure, service-log tails are printed in a collapsible ::group:: and stored in the result
  * all service logs are kept under results/logs/<case>/ and uploaded as an artifact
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
import traceback
import urllib.request
from collections import Counter
from pathlib import Path

from airlab.bench import results_dir, write_result
from airlab.compat import AIRFLOW_MAJOR, AIRFLOW_VERSION
from airlab.logutil import error, group, log, warn
from harness import af_observe as obs

TERMINAL = {"success", "failed"}
DATA = Path(os.environ.get("AIRLAB_DATA_DIR", "/tmp/airlab-data"))


class DiscoveryError(RuntimeError):
    pass


# ---------------- process stack ----------------
class Stack:
    def __init__(self, logdir: Path):
        self.procs: list[tuple[str, subprocess.Popen]] = []
        self.logdir = logdir
        logdir.mkdir(parents=True, exist_ok=True)

    def start(self, name, cmd):
        f = open(self.logdir / f"{name}.log", "w")
        p = subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, start_new_session=True)
        self.procs.append((name, p))
        log(f"started {name} pid={p.pid}: {' '.join(cmd)}")

    def check_alive(self):
        for name, p in self.procs:
            if p.poll() is not None:
                raise RuntimeError(f"service {name} exited early rc={p.returncode}\n{self.tail(name, 30)}")

    def tail(self, name, n=40):
        path = self.logdir / f"{name}.log"
        return "".join(path.read_text(errors="replace").splitlines(True)[-n:]) if path.exists() else ""

    def dump_tails(self, n=40):
        for name, _ in self.procs:
            with group(f"service log tail: {name} (last {n} lines)"):
                print(self.tail(name, n), flush=True)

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


def retry(fn, timeout, every=3.0, what="operation"):
    end, last = time.time() + timeout, None
    while time.time() < end:
        try:
            return fn()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(every)
    raise TimeoutError(f"{what} timed out after {timeout}s: {str(last)[-600:]}")


def cli(args, check=True):
    p = subprocess.run(["airflow", *args], capture_output=True, text=True)
    if check and p.returncode != 0:
        raise RuntimeError(f"airflow {' '.join(args)} rc={p.returncode}\n{p.stdout[-500:]}\n{p.stderr[-700:]}")
    return p


# ---------------- startup ----------------
def wait_api(stack, timeout=120):
    t0 = time.time()

    def ping():
        stack.check_alive()
        for path in ("/api/v2/monitor/health", "/health"):
            try:
                with urllib.request.urlopen(f"http://localhost:8080{path}", timeout=3) as r:
                    if r.status == 200:
                        log(f"api-server healthy via {path} after {time.time() - t0:.0f}s")
                        return True
            except Exception:  # noqa: BLE001
                pass
        raise RuntimeError("api not ready")
    retry(ping, timeout, 2, "api-server health")


def wait_workers(stack, n, timeout=90):
    end = time.time() + timeout
    while time.time() < end:
        stack.check_alive()
        ready = sum(1 for i in range(n) if " ready" in stack.tail(f"worker{i}", 200).lower())
        if ready >= n:
            log(f"{n} celery worker(s) ready")
            return
        time.sleep(3)
    warn(f"only some celery workers reported ready within {timeout}s; continuing")


def start_stack(a, stack):
    if AIRFLOW_MAJOR >= 3:
        stack.start("api-server", ["airflow", "api-server", "--port", "8080"])
        stack.start("dag-processor", ["airflow", "dag-processor"])
    stack.start("scheduler", ["airflow", "scheduler"])
    if "Celery" in os.environ.get("AIRFLOW__CORE__EXECUTOR", ""):
        for i in range(a.celery_workers):
            stack.start(f"worker{i}", ["airflow", "celery", "worker", "--concurrency",
                                       str(a.celery_concurrency), "-H", f"w{i}@%h"])
    if AIRFLOW_MAJOR >= 3:
        wait_api(stack)
    if a.celery_workers and "Celery" in os.environ.get("AIRFLOW__CORE__EXECUTOR", ""):
        wait_workers(stack, a.celery_workers)


# ---------------- DAG registration / triggering ----------------
def wait_registered(stack, dag_ids, timeout):
    t0, last = time.time(), 0.0
    while time.time() - t0 < timeout:
        stack.check_alive()
        try:
            reg = obs.registered_dag_ids()
        except Exception as e:  # noqa: BLE001
            reg = []
            log(f"DB query failed: {e}", "WARN")
        missing = [d for d in dag_ids if d not in reg]
        if not missing:
            log(f"DAGs registered after {time.time() - t0:.0f}s: {dag_ids}")
            return
        if time.time() - last > 15:
            last = time.time()
            log(f"waiting for DAG(s) {missing} to be registered; registered now: {reg}")
        time.sleep(3)
    raise DiscoveryError(
        f"DAG(s) {dag_ids} not registered after {timeout}s.\n"
        f"registered: {obs.registered_dag_ids()}\nimport errors: {json.dumps(obs.import_errors())[:1200]}\n"
        f"dag-processor tail:\n{stack.tail('dag-processor', 25)}\n"
        f"hint: check AIRFLOW__CORE__DAG_DISCOVERY_SAFE_MODE=False and that the file defines a DAG object")


def trigger(dag_id, timeout=120):
    retry(lambda: cli(["dags", "unpause", dag_id]), timeout, 3, f"unpause {dag_id}")
    run_id = f"airlab_{int(time.time() * 1000)}"
    retry(lambda: cli(["dags", "trigger", dag_id, "--run-id", run_id]), timeout, 3, f"trigger {dag_id}")
    log(f"triggered {dag_id} run_id={run_id}")
    return run_id


def safe_runs(dag_id):
    try:
        return obs.runs(dag_id)
    except Exception as e:  # noqa: BLE001
        log(f"DB runs() failed ({type(e).__name__}: {e}); using CLI fallback", "WARN")
        return obs.cli_runs(dag_id)


def wait_run(stack, dag_id, run_id, timeout):
    t0, last = time.time(), 0.0
    while time.time() - t0 < timeout:
        stack.check_alive()
        rs = [r for r in safe_runs(dag_id) if run_id is None or r["run_id"] == run_id]
        if time.time() - last > 15:
            last = time.time()
            detail = ""
            if rs and run_id:
                try:
                    detail = f" tasks={dict(Counter(t['state'] or 'none' for t in obs.tasks(dag_id, run_id)))}"
                except Exception:  # noqa: BLE001
                    pass
            log(f"heartbeat {dag_id}: runs={[(r['run_id'][-6:], r['state']) for r in rs]}{detail}")
        for r in rs:
            if r["state"] in TERMINAL:
                log(f"{dag_id} run {r['run_id']} finished: {r['state']} after {time.time() - t0:.0f}s")
                return r
        time.sleep(2)
    raise TimeoutError(f"run of {dag_id} did not finish within {timeout}s")


def spans(rows):
    return [(obs.to_dt(r["start_date"]), obs.to_dt(r["end_date"])) for r in rows
            if r.get("start_date") and r.get("end_date")]


def peak_concurrency(rows):
    ev = []
    for s, e in spans(rows):
        ev += [(s, 1), (e, -1)]
    cur = peak = 0
    for _, d in sorted(ev, key=lambda x: (x[0], x[1])):
        cur += d
        peak = max(peak, cur)
    return peak


def secs(a, b):
    a, b = obs.to_dt(a), obs.to_dt(b)
    return (b - a).total_seconds() if a and b else 0.0


# ---------------- scenarios ----------------
def sc_parallel(a, stack):
    wait_registered(stack, [a.dag_id], a.discover_timeout)
    t0 = time.perf_counter()
    run_id = trigger(a.dag_id)
    run = wait_run(stack, a.dag_id, run_id, a.timeout)
    wall = time.perf_counter() - t0
    rows = obs.tasks(a.dag_id, run_id)
    dr = secs(run["start_date"], run["end_date"]) or wall
    ideal = math.ceil(a.tasks / a.parallelism) * a.sleep
    sp = spans(rows)
    m = {"run_state": run["state"], "wall_seconds": wall, "dagrun_seconds": dr, "ideal_seconds": ideal,
         "efficiency": ideal / dr if dr else 0, "peak_concurrency": peak_concurrency(rows),
         "tasks_success": sum(1 for r in rows if r["state"] == "success"), "tasks_total": a.tasks,
         "task_states": dict(Counter(r["state"] for r in rows))}
    if sp:
        m["overhead_per_task_seconds"] = statistics.mean((e - s).total_seconds() for s, e in sp) - a.sleep
    return m["run_state"] == "success" and m["tasks_success"] == a.tasks, m


def sc_chain(a, stack):
    wait_registered(stack, [a.dag_id], a.discover_timeout)
    run_id = trigger(a.dag_id)
    run = wait_run(stack, a.dag_id, run_id, a.timeout)
    sp = sorted(spans(obs.tasks(a.dag_id, run_id)))
    gaps = [max(0.0, (sp[i + 1][0] - sp[i][1]).total_seconds()) for i in range(len(sp) - 1)]
    dr = secs(run["start_date"], run["end_date"])
    m = {"run_state": run["state"], "dagrun_seconds": dr, "hops": a.tasks,
         "seconds_per_hop": dr / a.tasks if a.tasks else 0}
    if gaps:
        m.update(mean_gap_seconds=statistics.mean(gaps), median_gap_seconds=statistics.median(gaps),
                 p95_gap_seconds=sorted(gaps)[int(0.95 * (len(gaps) - 1))], max_gap_seconds=max(gaps))
    return m["run_state"] == "success", m


def sc_asset(a, stack):
    wait_registered(stack, ["e07_asset_producer", "e07_asset_consumer"], a.discover_timeout)
    retry(lambda: cli(["dags", "unpause", "e07_asset_consumer"]), 120, 3, "unpause consumer")
    t0 = time.perf_counter()
    run_id = trigger("e07_asset_producer")
    wait_run(stack, "e07_asset_producer", run_id, a.timeout)
    t_prod = time.perf_counter() - t0
    run = wait_run(stack, "e07_asset_consumer", None, a.timeout)
    m = {"producer_seconds": t_prod, "producer_to_consumer_seconds": time.perf_counter() - t0,
         "consumer_state": run["state"], "consumer_run_type": run["run_type"],
         "runs_observed": len(safe_runs("e07_asset_consumer"))}
    return m["consumer_state"] == "success", m


def sc_catchup(a, stack):
    dag_id = "e07_catchup_demo"
    wait_registered(stack, [dag_id], a.discover_timeout)
    retry(lambda: cli(["dags", "unpause", dag_id]), 120, 3, "unpause")
    t0, last_n, stable_since, last = time.time(), -1, time.time(), 0.0
    while time.time() - t0 < a.timeout:
        stack.check_alive()
        rs = safe_runs(dag_id)
        if len(rs) != last_n:
            last_n, stable_since = len(rs), time.time()
        if time.time() - last > 15:
            last = time.time()
            log(f"heartbeat catchup: runs={len(rs)} states={dict(Counter(r['state'] for r in rs))}")
        if rs and all(r["state"] in TERMINAL for r in rs) and time.time() - stable_since > 20:
            break
        time.sleep(3)
    rs = safe_runs(dag_id)
    logical = sorted(str(r["logical_date"]) for r in rs)
    f = DATA / "e07_catchup.log"
    stamped = sorted(set(f.read_text().split())) if f.exists() else []
    ok = bool(rs) and all(r["state"] == "success" for r in rs) and len(stamped) == len(rs)
    return ok, {"runs_observed": len(rs), "runs_success": sum(r["state"] == "success" for r in rs),
                "distinct_ds_stamped": len(stamped), "logical_dates": logical, "ds_stamped": stamped,
                "run_types": dict(Counter(r["run_type"] for r in rs))}


def sc_resilience(a, stack):
    wait_registered(stack, [a.dag_id], a.discover_timeout)
    for n in ("e08_attempts.log", "e08_callback.log"):
        (DATA / n).unlink(missing_ok=True)
    run_id = trigger(a.dag_id)
    run = wait_run(stack, a.dag_id, run_id, a.timeout)
    time.sleep(3)  # let callbacks finish
    states = {r["task_id"]: r["state"] for r in obs.tasks(a.dag_id, run_id)}
    expected = dict(x.split("=") for x in a.expect)
    mism = {k: (v, states.get(k)) for k, v in expected.items() if states.get(k) != v}
    att = DATA / "e08_attempts.log"
    attempts = att.read_text().split() if att.exists() else []
    cb = (DATA / "e08_callback.log").exists()
    m = {"run_state": run["state"], "task_states": states, "mismatches": mism,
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
    ap.add_argument("--timeout", type=int, default=600, help="max seconds to wait for a DagRun")
    ap.add_argument("--discover-timeout", type=int, default=150, help="max seconds for a DAG to be registered")
    ap.add_argument("--celery-workers", type=int, default=1)
    ap.add_argument("--celery-concurrency", type=int, default=4)
    ap.add_argument("--expect", action="append", default=[], help="task=state (resilience)")
    ap.add_argument("--param", action="append", default=[])
    a = ap.parse_args()
    params = dict(p.split("=", 1) for p in a.param)
    log(f"scenario={a.scenario} case={a.case} airflow={AIRFLOW_VERSION} "
        f"executor={os.environ.get('AIRFLOW__CORE__EXECUTOR')} db={os.environ.get('AIRFLOW__DATABASE__SQL_ALCHEMY_CONN', '')[:30]}…")
    DATA.mkdir(parents=True, exist_ok=True)
    logdir = results_dir() / "logs" / a.case
    stack = Stack(logdir)
    status, metrics = "error", {}
    try:
        start_stack(a, stack)
        ok, metrics = SCENARIOS[a.scenario](a, stack)
        status = "ok" if ok else "fail"
    except DiscoveryError as e:
        status, metrics = "error", {"error": str(e)[:3000]}
    except TimeoutError as e:
        status, metrics = "timeout", {"error": str(e)[:1500]}
    except Exception:  # noqa: BLE001
        status, metrics = "error", {"error": traceback.format_exc()[-2500:]}
    finally:
        if status != "ok":
            error(f"{a.case}: {status} — {metrics.get('error', metrics)}".replace("\n", " | ")[:900])
            stack.dump_tails(40)
            metrics.setdefault("diagnostics", {})
            try:
                metrics["diagnostics"] = {"registered_dags": obs.registered_dag_ids(),
                                          "import_errors": obs.import_errors()}
            except Exception as e:  # noqa: BLE001
                metrics["diagnostics"] = {"error": str(e)}
        stack.stop()
        task_logs = Path(os.environ.get("AIRFLOW_HOME", ".")) / "logs"
        if task_logs.exists():
            shutil.copytree(task_logs, logdir / "airflow-task-logs", dirs_exist_ok=True)
    write_result(a.experiment, a.case, status, metrics,
                 {**params, "scenario": a.scenario, "parallelism": a.parallelism, "tasks": a.tasks, "sleep": a.sleep})
    with group(f"RESULT {a.case}: {status}"):
        print(json.dumps(metrics, indent=2, default=str)[:4000], flush=True)
    return 0 if status == "ok" else 1


if __name__ == "__main__":
    sys.exit(main())

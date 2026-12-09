"""Run a command N times, stream + tee its output, time it, record a result JSON.

Usage:
  python -m harness.time_cmd --experiment e01 --case py3.11 [--param k=v ...] [--repeat 2]
      [--expect-fail [--expect-rc N] [--expect-pattern TEXT]] [--baseline] [--timeout 1800] -- <command...>

--expect-fail passes only if the command fails AND (when given) with that exit code / output text,
so a cell cannot "pass" because of an unrelated crash.
"""
from __future__ import annotations

import argparse
import os
import re
import statistics
import subprocess
import sys
import threading
import time
from collections import deque
from pathlib import Path

from airlab.bench import results_dir, write_result
from airlab.logutil import group, log


def run(cmd, timeout, tee_path: Path, pattern: str | None):
    t0 = time.perf_counter()
    tail, matched, timed_out = deque(maxlen=120), False, False
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)

    def kill():
        nonlocal timed_out
        timed_out = True
        p.kill()

    timer = threading.Timer(timeout, kill)
    timer.start()
    with open(tee_path, "a") as f:
        for line in p.stdout:
            sys.stdout.write(line)
            sys.stdout.flush()
            f.write(line)
            tail.append(line)
            if pattern and pattern in line:
                matched = True
    rc = p.wait()
    timer.cancel()
    return rc, time.perf_counter() - t0, timed_out, matched, "".join(tail)


def main() -> int:
    argv = sys.argv[1:]
    if "--" not in argv:
        print(__doc__)
        return 2
    i = argv.index("--")
    opts, cmd = argv[:i], argv[i + 1:]
    ap = argparse.ArgumentParser()
    ap.add_argument("--experiment", required=True)
    ap.add_argument("--case", required=True)
    ap.add_argument("--param", action="append", default=[])
    ap.add_argument("--repeat", type=int, default=1)
    ap.add_argument("--expect-fail", action="store_true")
    ap.add_argument("--expect-rc", type=int)
    ap.add_argument("--expect-pattern")
    ap.add_argument("--baseline", action="store_true")
    ap.add_argument("--timeout", type=int, default=1800)
    a = ap.parse_args(opts)
    params = dict(p.split("=", 1) for p in a.param)

    logs = results_dir() / "logs"
    logs.mkdir(exist_ok=True)
    tee = logs / f"{re.sub(r'[^A-Za-z0-9._-]+', '_', a.experiment + '__' + a.case)}.log"
    log(f"experiment={a.experiment} case={a.case} repeat={a.repeat} expect_fail={a.expect_fail}")
    log(f"command: {' '.join(cmd)}")

    baseline = None
    if a.baseline:
        with group("baseline: airflow version (CLI start-up cost)"):
            _, baseline, _, _, _ = run(["airflow", "version"], 300, tee, None)
            log(f"baseline start-up {baseline:.2f}s")

    walls, rcs, to_any, matched_all, last_tail = [], [], False, True, ""
    for n in range(1, a.repeat + 1):
        with group(f"run {n}/{a.repeat}: {' '.join(cmd)[:120]}"):
            rc, wall, to, matched, tail = run(cmd, a.timeout, tee, a.expect_pattern)
        log(f"run {n}: rc={rc} wall={wall:.2f}s timed_out={to}")
        walls.append(wall); rcs.append(rc); to_any |= to
        matched_all &= (matched or not a.expect_pattern)
        last_tail = tail

    if a.expect_fail:
        ok = all(rc != 0 for rc in rcs)
        reasons = []
        if a.expect_rc is not None and not all(rc == a.expect_rc for rc in rcs):
            ok = False; reasons.append(f"exit codes {rcs} != expected {a.expect_rc}")
        if a.expect_pattern and not matched_all:
            ok = False; reasons.append(f"output never contained {a.expect_pattern!r}")
    else:
        ok, reasons = all(rc == 0 for rc in rcs), []
    status = "timeout" if to_any else ("ok" if ok else "fail")

    metrics = {"wall_seconds_min": min(walls), "wall_seconds_median": statistics.median(walls),
               "wall_seconds_max": max(walls), "runs": a.repeat, "return_codes": rcs,
               "expected_failure": a.expect_fail}
    if a.expect_fail:
        metrics["failure_reason_matched"] = ok
    if baseline is not None:
        metrics["cli_startup_seconds"] = baseline
        metrics["net_seconds_median"] = max(0.0, statistics.median(walls) - baseline)
    if status != "ok":
        metrics["error"] = "; ".join(reasons) or f"rc={rcs}"
        metrics["output_tail"] = last_tail[-2500:]
    write_result(a.experiment, a.case, status, metrics, params)
    log(f"RESULT {a.experiment}/{a.case}: {status}")
    return 0 if status == "ok" else 1


if __name__ == "__main__":
    sys.exit(main())

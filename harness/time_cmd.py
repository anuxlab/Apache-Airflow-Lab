"""Run a command N times, time it, record a result JSON.

Usage:
  python -m harness.time_cmd --experiment e01 --case py3.11 \
      [--param k=v ...] [--repeat 2] [--expect-fail] [--baseline] [--timeout 1800] \
      -- <command...>
"""
from __future__ import annotations

import argparse
import statistics
import subprocess
import sys
import time

from airlab.bench import write_result


def run(cmd, timeout):
    t0 = time.perf_counter()
    try:
        rc = subprocess.run(cmd, timeout=timeout).returncode
        return rc, time.perf_counter() - t0, False
    except subprocess.TimeoutExpired:
        return -9, time.perf_counter() - t0, True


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
    ap.add_argument("--baseline", action="store_true",
                    help="also time `airflow version` to estimate CLI start-up overhead")
    ap.add_argument("--timeout", type=int, default=1800)
    a = ap.parse_args(opts)
    params = dict(p.split("=", 1) for p in a.param)

    baseline = None
    if a.baseline:
        _, baseline, _ = run(["airflow", "version"], 300)

    walls, rcs, timed_out = [], [], False
    for _ in range(a.repeat):
        rc, wall, to = run(cmd, a.timeout)
        walls.append(wall)
        rcs.append(rc)
        timed_out = timed_out or to

    all_ok = all((rc != 0) if a.expect_fail else (rc == 0) for rc in rcs)
    status = "timeout" if timed_out else ("ok" if all_ok else "fail")
    metrics = {
        "wall_seconds_min": min(walls),
        "wall_seconds_median": statistics.median(walls),
        "wall_seconds_max": max(walls),
        "runs": a.repeat,
        "return_codes": rcs,
        "expected_failure": a.expect_fail,
    }
    if baseline is not None:
        metrics["cli_startup_seconds"] = baseline
        metrics["net_seconds_median"] = max(0.0, statistics.median(walls) - baseline)
    write_result(a.experiment, a.case, status, metrics, params)
    return 0 if status == "ok" else 1


if __name__ == "__main__":
    sys.exit(main())

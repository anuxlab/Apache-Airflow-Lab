"""Build commit-ready results for ONE experiment workflow (only successful cells).

  python -m harness.publish_results --collected collected --out docs/results/05-executor-parallelism \
      --title "E06 ..." --prefix e06
Writes: SUMMARY.md, results.csv, raw/*.json.  Exits 0 without writing anything if no cell succeeded.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import statistics
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from harness.aggregate import SKIP_COLS, fmt, load, render


def by(results, exp):
    return [r for r in results if r["experiment"].startswith(exp)]


def m(r, k, default=None):
    return r["metrics"].get(k, default)


def observations(results):
    o = []
    # E05: cost of top-level I/O
    p = by(results, "e05")
    pairs = defaultdict(dict)
    for r in p:
        pairs[(r["params"].get("dags"), r["params"].get("tasks"))][r["params"].get("style")] = m(r, "load_seconds_median")
    for (d, t), v in sorted(pairs.items(), key=lambda x: (int(x[0][0] or 0), int(x[0][1] or 0))):
        if "lean" in v and "toplevel_io" in v and v["lean"]:
            o.append(f"E05 {d} DAGs × {t} tasks: top-level I/O parse = {v['toplevel_io']:.2f}s vs lean {v['lean']:.2f}s "
                     f"(**+{v['toplevel_io'] - v['lean']:.2f}s, ×{v['toplevel_io'] / v['lean']:.1f}**)")
    # E06 / E09: efficiency
    for exp, label in (("e06", "E06"), ("e09", "E09")):
        rs = [r for r in by(results, exp) if m(r, "efficiency") is not None]
        if rs:
            best, worst = max(rs, key=lambda r: m(r, "efficiency")), min(rs, key=lambda r: m(r, "efficiency"))
            o.append(f"{label}: best efficiency **{m(best, 'efficiency'):.0%}** ({best['case']}, peak concurrency "
                     f"{m(best, 'peak_concurrency')}); worst {m(worst, 'efficiency'):.0%} ({worst['case']}).")
            ov = [m(r, "overhead_per_task_seconds") for r in rs if m(r, "overhead_per_task_seconds") is not None]
            if ov:
                o.append(f"{label}: mean per-task overhead beyond the sleep = {statistics.mean(ov):.2f}s.")
    # E04 mapped vs static
    e4 = defaultdict(dict)
    for r in by(results, "e04"):
        e4[r["params"].get("n")][r["params"].get("variant")] = m(r, "net_seconds_median")
    for n, v in sorted(e4.items(), key=lambda x: int(x[0] or 0)):
        if "mapped" in v and "static" in v and v["static"]:
            o.append(f"E04 N={n}: mapped {v['mapped']:.1f}s vs static {v['static']:.1f}s (net of CLI start-up).")
    # E03
    e3 = [r for r in by(results, "e03_etl") if not r["metrics"].get("expected_failure")]
    if e3:
        o.append("E03: " + ", ".join(f"{r['case']} {m(r, 'net_seconds_median', m(r, 'wall_seconds_median')):.1f}s" for r in e3)
                 + " (each run executed twice; warehouse verified idempotent).")
    if any(r["metrics"].get("expected_failure") and r["status"] == "ok" for r in by(results, "e03_etl")):
        o.append("E03: the quality gate tripped on 50% dirty data with the expected `reject rate` message (non-retryable failure).")
    # E10
    e10 = sorted(by(results, "e10"), key=lambda r: float(r["params"].get("idle_sleep", 0) or 0))
    if e10:
        o.append("E10 per-hop gap by scheduler_idle_sleep_time: " + "; ".join(
            f"{r['params'].get('idle_sleep')}s → mean {m(r, 'mean_gap_seconds', 0):.2f}s / p95 {m(r, 'p95_gap_seconds', 0):.2f}s"
            for r in e10))
    # E07
    for r in by(results, "e07"):
        if "logical_dates" in r["metrics"]:
            o.append(f"E07 catchup @ {r['env'].get('airflow')}: {m(r, 'runs_observed')} runs, run types {m(r, 'run_types')}, "
                     f"logical dates {m(r, 'logical_dates')}.")
        if "producer_to_consumer_seconds" in r["metrics"]:
            o.append(f"E07 asset @ {r['env'].get('airflow')}: producer→consumer {m(r, 'producer_to_consumer_seconds'):.1f}s, "
                     f"consumer run_type `{m(r, 'consumer_run_type')}`.")
    # E08
    for r in by(results, "e08"):
        o.append(f"E08 @ {r['env'].get('airflow')}: flaky task needed {m(r, 'flaky_attempts')} attempts; states {m(r, 'task_states')}.")
    # E00/E01/E02
    for r in by(results, "e00"):
        o.append(f"E00 {r['case']}: `airflow version` median {m(r, 'wall_seconds_median'):.2f}s.")
    for r in by(results, "e01"):
        o.append(f"E01 {r['case']}: hello DAG median {m(r, 'wall_seconds_median'):.2f}s (net {m(r, 'net_seconds_median', 0):.2f}s).")
    for r in by(results, "e02"):
        o.append(f"E02 {r['case']}: all quality gates passed in {m(r, 'wall_seconds_median'):.2f}s.")
    return o


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--collected", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--title", required=True)
    ap.add_argument("--prefix", action="append", required=True)
    a = ap.parse_args()

    everything = load(Path(a.collected))
    mine = [r for r in everything if any(r["experiment"].startswith(p) for p in a.prefix)]
    ok = [r for r in mine if r["status"] == "ok"]
    print(f"[publish] {len(mine)} results for {a.prefix}, {len(ok)} ok")
    if not ok:
        print("[publish] nothing successful to publish; skipping")
        return 0

    out = Path(a.out)
    raw = out / "raw"
    if raw.exists():
        shutil.rmtree(raw)
    raw.mkdir(parents=True, exist_ok=True)
    for r in ok:
        (raw / f"{r['experiment']}__{r['case']}.json".replace("/", "_")).write_text(json.dumps(r, indent=2, default=str))

    run_url = "{}/{}/actions/runs/{}".format(os.environ.get("GITHUB_SERVER_URL", "https://github.com"),
                                             os.environ.get("GITHUB_REPOSITORY", "<repo>"),
                                             os.environ.get("GITHUB_RUN_ID", "local"))
    skipped = len(mine) - len(ok)
    versions = sorted({r["env"].get("airflow", "?") for r in ok})
    head = [f"# {a.title}", "",
            f"- Generated: {datetime.now(timezone.utc):%Y-%m-%d %H:%M UTC}", f"- Workflow run: {run_url}",
            f"- Airflow: {', '.join(versions)} · Python: {', '.join(sorted({r['env'].get('python', '?') for r in ok}))}",
            f"- Runner: {ok[0]['env'].get('runner_os', '?')} (GitHub-hosted, {ok[0]['env'].get('cpu_count')} vCPU)",
            f"- Cells published: **{len(ok)}**" + (f" · cells omitted (not successful): {skipped}" if skipped else ""), ""]
    obs = observations(ok)
    if obs:
        head += ["## Key observations", ""] + [f"- {x}" for x in obs] + [""]
    head += ["> Numbers come from shared 2-vCPU runners: compare ratios between cells, not absolute values.", ""]
    body = render(ok, "Results")
    (out / "SUMMARY.md").write_text("\n".join(head) + "\n" + body + "\n")

    keys = sorted({k for r in ok for k, v in r["metrics"].items() if k not in SKIP_COLS and not isinstance(v, (list, dict))})
    import csv
    with open(out / "results.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["experiment", "case", "airflow", "python"] + keys)
        for r in ok:
            w.writerow([r["experiment"], r["case"], r["env"].get("airflow"), r["env"].get("python")]
                       + [fmt(r["metrics"].get(k, "")) if isinstance(r["metrics"].get(k), float) else r["metrics"].get(k, "") for k in keys])
    print(f"[publish] wrote {out}/SUMMARY.md ({len(obs)} observations)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

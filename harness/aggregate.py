"""Turn result JSON files into a Markdown report (used for every job summary).

  python -m harness.aggregate <dir> [--title "..."] [--csv out.csv]
"""
from __future__ import annotations

import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path

PRIORITY = ["wall_seconds_median", "net_seconds_median", "dagrun_seconds", "ideal_seconds",
            "efficiency", "peak_concurrency", "overhead_per_task_seconds",
            "load_seconds_median", "dags_per_sec", "tasks_per_sec", "mean_gap_seconds",
            "p95_gap_seconds", "runs_observed", "tasks_success", "import_errors"]


def fmt(v):
    if isinstance(v, float):
        return f"{v:.3f}" if abs(v) < 100 else f"{v:.1f}"
    return str(v)


def load(root: Path):
    out = []
    for p in sorted(root.rglob("*.json")):
        try:
            d = json.loads(p.read_text())
            if "experiment" in d and "metrics" in d:
                out.append(d)
        except Exception:
            pass
    return out


def render(results, title):
    lines = [f"## {title}", "", f"_{len(results)} result file(s)_", ""]
    groups = defaultdict(list)
    for r in results:
        groups[r["experiment"]].append(r)
    for exp, rs in groups.items():
        keys = []
        for r in rs:
            for k, v in r["metrics"].items():
                if isinstance(v, (int, float, str, bool)) and k not in keys:
                    keys.append(k)
        keys.sort(key=lambda k: (PRIORITY.index(k) if k in PRIORITY else 99, keys.index(k)))
        keys = keys[:9]
        lines += [f"### {exp}", "", "| case | status | airflow | " + " | ".join(keys) + " |",
                  "|---|---|---|" + "---|" * len(keys)]
        for r in rs:
            row = [r["case"], r["status"], r["env"].get("airflow", "?")]
            row += [fmt(r["metrics"].get(k, "")) for k in keys]
            icon = {"ok": "✅", "fail": "❌", "timeout": "⏱️", "error": "💥"}.get(r["status"], "")
            row[1] = f"{icon} {r['status']}"
            lines.append("| " + " | ".join(row) + " |")
        lines.append("")
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("dir")
    ap.add_argument("--title", default="Benchmark results")
    ap.add_argument("--csv")
    a = ap.parse_args()
    res = load(Path(a.dir))
    print(render(res, a.title))
    if a.csv:
        keys = sorted({k for r in res for k in r["metrics"] if not isinstance(r["metrics"][k], (list, dict))})
        with open(a.csv, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["experiment", "case", "status", "airflow", "python"] + keys)
            for r in res:
                w.writerow([r["experiment"], r["case"], r["status"], r["env"].get("airflow"),
                            r["env"].get("python")] + [r["metrics"].get(k, "") for k in keys])


if __name__ == "__main__":
    main()

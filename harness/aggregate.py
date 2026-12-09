"""Turn result JSON files into a Markdown report (used for every job summary).

  python -m harness.aggregate <dir> [--title "..."] [--csv out.csv] [--only-ok]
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
SKIP_COLS = {"error", "output_tail", "return_codes", "diagnostics"}


def fmt(v):
    if isinstance(v, float):
        return f"{v:.3f}" if abs(v) < 100 else f"{v:.1f}"
    return str(v)


def load(root: Path, only_ok=False):
    out = []
    for p in sorted(root.rglob("*.json")):
        try:
            d = json.loads(p.read_text())
        except Exception:  # noqa: BLE001
            continue
        if isinstance(d, dict) and "experiment" in d and "metrics" in d:
            if not only_ok or d.get("status") == "ok":
                out.append(d)
    return out


def render(results, title):
    lines = [f"## {title}", "", f"_{len(results)} result file(s)_", ""]
    groups = defaultdict(list)
    for r in results:
        groups[r["experiment"]].append(r)
    failures = []
    for exp, rs in groups.items():
        keys = []
        for r in rs:
            for k, v in r["metrics"].items():
                if k not in SKIP_COLS and isinstance(v, (int, float, str, bool)) and k not in keys:
                    keys.append(k)
        order = list(keys)  # snapshot: list.sort() empties the list while sorting
        keys = sorted(order, key=lambda k: (PRIORITY.index(k) if k in PRIORITY else 99, order.index(k)))[:9]
        lines += [f"### {exp}", "", "| case | status | airflow | " + " | ".join(keys) + " |",
                  "|---|---|---|" + "---|" * len(keys)]
        for r in rs:
            icon = {"ok": "✅", "fail": "❌", "timeout": "⏱️", "error": "💥"}.get(r["status"], "")
            row = [r["case"], f"{icon} {r['status']}", r["env"].get("airflow", "?")]
            row += [fmt(r["metrics"].get(k, "")) for k in keys]
            lines.append("| " + " | ".join(row) + " |")
            if r["status"] != "ok":
                failures.append(r)
        lines.append("")
    if failures:
        lines += ["### Failure details", ""]
        for r in failures:
            m = r["metrics"]
            lines += [f"<details><summary>{r['experiment']} / {r['case']} — {r['status']}</summary>", "",
                      "```text", str(m.get("error", ""))[:1500], "```"]
            if m.get("output_tail"):
                lines += ["last output:", "```text", str(m["output_tail"])[-1500:], "```"]
            if m.get("mismatches"):
                lines += ["state mismatches (expected, actual):", "```text", str(m["mismatches"]), "```"]
            lines += ["</details>", ""]
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("dir")
    ap.add_argument("--title", default="Benchmark results")
    ap.add_argument("--csv")
    ap.add_argument("--only-ok", action="store_true")
    a = ap.parse_args()
    res = load(Path(a.dir), a.only_ok)
    print(render(res, a.title))
    if a.csv:
        keys = sorted({k for r in res for k, v in r["metrics"].items()
                       if k not in SKIP_COLS and not isinstance(v, (list, dict))})
        with open(a.csv, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["experiment", "case", "status", "airflow", "python"] + keys)
            for r in res:
                w.writerow([r["experiment"], r["case"], r["status"], r["env"].get("airflow"),
                            r["env"].get("python")] + [r["metrics"].get(k, "") for k in keys])


if __name__ == "__main__":
    main()

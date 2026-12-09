"""Failure-time helper: print the useful part of every log we have, and add it to the job summary."""
from __future__ import annotations

import re
from pathlib import Path

from airlab.bench import results_dir
from airlab.logutil import group, summary

KEEP = re.compile(r"error|traceback|exception|critical|failed|denied|refused|not found|timeout", re.I)


def tail(path: Path, n: int):
    return path.read_text(errors="replace").splitlines()[-n:]


def main():
    root = results_dir()
    logs = sorted(p for p in root.rglob("*.log") if "airflow-task-logs" not in str(p))
    if not logs:
        print("no logs found under", root)
        return
    md = ["### 🔎 Debug dump (failure)", ""]
    for p in logs:
        lines = tail(p, 400)
        with group(f"{p.relative_to(root)} (last 60 lines)"):
            print("\n".join(lines[-60:]), flush=True)
        hits = [l for l in lines if KEEP.search(l)][-12:]
        md += [f"<details><summary><code>{p.relative_to(root)}</code> — {len(hits)} suspicious line(s)</summary>", "",
               "```text", "\n".join(hits)[-3000:] or "(none)", "```", "</details>", ""]
    task_logs = [p for p in root.rglob("*.log") if "airflow-task-logs" in str(p)]
    md.append(f"_Task logs captured: {len(task_logs)} file(s) — see the uploaded artifact._")
    summary("\n".join(md))


if __name__ == "__main__":
    main()

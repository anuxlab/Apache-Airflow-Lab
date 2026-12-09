"""Generate synthetic DAG files for parse-time benchmarks (E05)."""
from __future__ import annotations

from pathlib import Path

TEMPLATE = '''from datetime import datetime, timezone
{prelude}
from airlab.compat import DAG, EmptyOperator

with DAG("gen_{i:05d}", start_date=datetime(2024, 1, 1, tzinfo=timezone.utc), schedule=None,
         catchup=False, tags=["generated"]) as dag:
    prev = None
    for t in range({tasks}):
        op = EmptyOperator(task_id=f"t{{t}}")
        if prev is not None:
            prev >> op
        prev = op
'''

STYLES = {
    "lean": "",
    # simulates anti-pattern: expensive work (API/DB call, big import) at module top level
    "toplevel_io": "import time\ntime.sleep(0.02)  # pretend: requests.get(...) / DB query at import time",
}


def generate(folder: Path, n_dags: int, tasks_per_dag: int, style: str = "lean") -> list[Path]:
    folder.mkdir(parents=True, exist_ok=True)
    prelude = STYLES[style]
    out = []
    for i in range(n_dags):
        p = folder / f"gen_{i:05d}.py"
        p.write_text(TEMPLATE.format(prelude=prelude, i=i, tasks=tasks_per_dag))
        out.append(p)
    return out

"""Environment diagnostics printed at the start of every job (never fails the job).
Answers: which Airflow/DagBag API is this? are my DAG files even discoverable? is the DB reachable?"""
from __future__ import annotations

import os
import platform
import subprocess
import sys
from pathlib import Path

from airlab.bench import results_dir
from airlab.logutil import group

OUT = []


def p(msg=""):
    print(msg, flush=True)
    OUT.append(str(msg))


def mask(k, v):
    if any(x in k.upper() for x in ("SECRET", "PASSWORD", "FERNET")):
        return "***"
    if "CONN" in k.upper() or "BACKEND" in k.upper():
        import re
        return re.sub(r"://([^:/]+):[^@]+@", r"://\1:***@", v)
    return v


def main():
    with group("airlab diagnostics"):
        p(f"python {platform.python_version()} on {platform.platform()} cpus={os.cpu_count()}")
        try:
            from importlib.metadata import version
            for pkg in ("apache-airflow", "apache-airflow-core", "apache-airflow-task-sdk",
                        "apache-airflow-providers-standard", "apache-airflow-providers-celery",
                        "apache-airflow-providers-postgres", "psycopg2-binary", "sqlalchemy", "celery"):
                try:
                    p(f"  {pkg}=={version(pkg)}")
                except Exception:  # noqa: BLE001
                    pass
        except Exception as e:  # noqa: BLE001
            p(f"version lookup failed: {e}")
        p("--- environment (AIRFLOW__*, AIRLAB_*, PYTHON*)")
        for k in sorted(os.environ):
            if k.startswith(("AIRFLOW", "AIRLAB", "PYTHONPATH", "PYTHONUNBUFFERED")):
                p(f"  {k}={mask(k, os.environ[k])}")
        try:
            from airlab.compat import dagbag_signature, load_dags
            p("--- DagBag API")
            p(f"  {dagbag_signature()}")
            folder = os.environ.get("AIRFLOW__CORE__DAGS_FOLDER", "dags")
            p(f"--- DAG files in {folder} (safe-mode visible = contains both 'airflow' and 'dag')")
            for f in sorted(Path(folder).glob("*.py")):
                t = f.read_text(errors="replace").lower()
                p(f"  {f.name:34s} safe_mode_visible={'airflow' in t and 'dag' in t}")
            res = load_dags(folder, safe_mode=False)
            p(f"--- load_dags: method={res.method}")
            p(f"  dags={sorted(res.dags)}")
            for f, e in res.errors.items():
                p(f"  IMPORT ERROR {f}: {e.strip().splitlines()[-1] if e.strip() else e}")
        except Exception as e:  # noqa: BLE001
            p(f"DAG diagnostics failed: {type(e).__name__}: {e}")
        for cmd in (["airflow", "config", "get-value", "core", "executor"],
                    ["airflow", "config", "get-value", "core", "dag_discovery_safe_mode"],
                    ["airflow", "db", "check"]):
            try:
                r = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
                last = (r.stdout.strip() or r.stderr.strip()).splitlines()[-1:] or [""]
                p(f"$ {' '.join(cmd)} -> rc={r.returncode} {last[0][:200]}")
            except Exception as e:  # noqa: BLE001
                p(f"$ {' '.join(cmd)} failed: {e}")
    try:
        (results_dir() / "diagnostics.txt").write_text("\n".join(OUT))
    except Exception:  # noqa: BLE001
        pass


if __name__ == "__main__":
    main()
    sys.exit(0)

"""Benchmark result schema + helpers. One JSON file per (experiment, case)."""
from __future__ import annotations

import json
import os
import platform
import re
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path


def results_dir() -> Path:
    p = Path(os.environ.get("AIRLAB_RESULTS_DIR", "results"))
    p.mkdir(parents=True, exist_ok=True)
    return p


def airflow_version() -> str:
    try:
        from importlib.metadata import version

        return version("apache-airflow")
    except Exception:
        return "unknown"


def env_meta() -> dict:
    return {
        "airflow": airflow_version(),
        "python": platform.python_version(),
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
        "github_workflow": os.environ.get("GITHUB_WORKFLOW"),
        "github_run_id": os.environ.get("GITHUB_RUN_ID"),
        "github_run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
        "runner_os": os.environ.get("RUNNER_OS"),
        "executor": os.environ.get("AIRFLOW__CORE__EXECUTOR"),
    }


def _safe(s: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "_", s)


def write_result(experiment: str, case: str, status: str, metrics: dict,
                 params: dict | None = None) -> Path:
    doc = {
        "experiment": experiment,
        "case": case,
        "status": status,  # ok | fail | timeout | error
        "metrics": metrics,
        "params": params or {},
        "env": env_meta(),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    path = results_dir() / f"{_safe(experiment)}__{_safe(case)}.json"
    path.write_text(json.dumps(doc, indent=2, default=str))
    print(f"[airlab] wrote {path}")
    return path


@contextmanager
def timer():
    box = {"seconds": 0.0}
    t0 = time.perf_counter()
    try:
        yield box
    finally:
        box["seconds"] = time.perf_counter() - t0

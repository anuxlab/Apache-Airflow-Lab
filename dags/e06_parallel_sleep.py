"""E06/E09 (advanced): N independent sleep tasks -> measures executor parallel efficiency.
Env: AIRLAB_PAR_TASKS, AIRLAB_PAR_SLEEP, AIRLAB_PAR_PARALLELISM.
ideal_time = ceil(N / P) * sleep ; efficiency = ideal / observed.
"""
# airflow dag file: this comment keeps the words 'airflow' and 'dag' in the file so
# Airflow's safe-mode discovery does not skip it (we also disable safe mode in CI).
import os
import time
from datetime import datetime, timezone

from airlab.compat import dag, task

N = int(os.environ.get("AIRLAB_PAR_TASKS", "16"))
S = float(os.environ.get("AIRLAB_PAR_SLEEP", "5"))
P = int(os.environ.get("AIRLAB_PAR_PARALLELISM", "16"))


def _sleep(seconds: float) -> float:
    time.sleep(seconds)
    return seconds


@dag(dag_id="e06_parallel_sleep", schedule=None, start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
     catchup=False, max_active_tasks=P, tags=["airlab", "advanced", "benchmark"], doc_md=__doc__)
def e06_parallel_sleep():
    for i in range(N):
        task(task_id=f"sleep_{i:03d}")(_sleep)(S)


dag_e06_parallel_sleep = e06_parallel_sleep()
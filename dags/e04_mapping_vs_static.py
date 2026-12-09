"""E04 (intermediate): dynamic task mapping (runtime fan-out) vs static loop (parse-time fan-out).

Both compute sum(i*i for i in range(N)). N comes from AIRLAB_MAP_N.
Hypothesis: mapped keeps the DAG file tiny/constant to parse; static makes parse cost and
serialized-DAG size grow with N, but N is fixed at parse time.
"""
# airflow dag file: this comment keeps the words 'airflow' and 'dag' in the file so
# Airflow's safe-mode discovery does not skip it (we also disable safe mode in CI).
import os
from datetime import datetime, timezone

from airlab.compat import dag, task

N = int(os.environ.get("AIRLAB_MAP_N", "10"))
START = datetime(2024, 1, 1, tzinfo=timezone.utc)


@task
def _total(vals) -> int:
    t = sum(vals)
    print(f"total={t}")
    return t


@dag(dag_id="e04_mapped", schedule=None, start_date=START, catchup=False, tags=["airlab", "intermediate"])
def e04_mapped():
    @task
    def make_items() -> list[int]:
        return list(range(N))

    @task
    def square(x: int) -> int:
        return x * x

    _total(square.expand(x=make_items()))


def _sq(x: int) -> int:
    return x * x


@dag(dag_id="e04_static", schedule=None, start_date=START, catchup=False, tags=["airlab", "intermediate"])
def e04_static():
    outs = [task(task_id=f"square_{i:04d}")(_sq)(i) for i in range(N)]
    _total(outs)


dag_e04_mapped = e04_mapped()
dag_e04_static = e04_static()
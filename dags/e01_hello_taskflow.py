"""E01 (beginner): the smallest useful TaskFlow DAG.

Learning goals: @dag/@task, return-value XComs, retries via default_args,
tags for discoverability. Keep top-level code cheap (no I/O at import time).
"""
# airflow dag file: this comment keeps the words 'airflow' and 'dag' in the file so
# Airflow's safe-mode discovery does not skip it (we also disable safe mode in CI).
from datetime import datetime, timedelta, timezone

from airlab.compat import dag, task


@dag(
    dag_id="e01_hello_taskflow",
    schedule=None,
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=1)},
    tags=["airlab", "beginner"],
    doc_md=__doc__,
)
def e01_hello_taskflow():
    @task
    def extract() -> list[dict]:
        return [{"sku": "A", "qty": 2, "price": 10.0}, {"sku": "B", "qty": 1, "price": 99.5}]

    @task
    def transform(rows: list[dict]) -> float:
        return sum(r["qty"] * r["price"] for r in rows)

    @task
    def load(total: float) -> None:
        print(f"revenue_total={total}")
        assert total == 119.5

    load(transform(extract()))


dag_e01_hello_taskflow = e01_hello_taskflow()
"""E02 (beginner): a DAG that satisfies the team's quality policy (see tests/)."""
# airflow dag file: this comment keeps the words 'airflow' and 'dag' in the file so
# Airflow's safe-mode discovery does not skip it (we also disable safe mode in CI).
from datetime import datetime, timedelta, timezone

from airlab.compat import dag, task


@dag(
    dag_id="e02_quality_target",
    schedule=None,
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-platform", "retries": 2, "retry_delay": timedelta(seconds=1)},
    tags=["airlab", "beginner", "etl"],
    doc_md="Policy-compliant example: owner, retries, tags, doc_md, max_active_runs.",
)
def e02_quality_target():
    @task
    def a():
        return 1

    @task
    def b(x):
        return x + 1

    b(a())


dag_e02_quality_target = e02_quality_target()
"""E08 (advanced): failure handling patterns.
flaky (retries, succeeds on 3rd try) | always_fail (+callback) | downstream (upstream_failed)
branch -> path_a / path_b(skipped) -> join (none_failed_min_one_success) | cleanup (all_done)
Expected: flaky=success always_fail=failed downstream=upstream_failed path_a=success
          path_b=skipped join=success cleanup=success ; DagRun=failed
"""
# airflow dag file: this comment keeps the words 'airflow' and 'dag' in the file so
# Airflow's safe-mode discovery does not skip it (we also disable safe mode in CI).
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airlab.compat import dag, get_current_context, task

DATA = Path(os.environ.get("AIRLAB_DATA_DIR", "/tmp/airlab-data"))


def _append(name: str, line: str):
    DATA.mkdir(parents=True, exist_ok=True)
    with open(DATA / name, "a") as f:
        f.write(line + "\n")


def _on_failure(context):
    _append("e08_callback.log", f"failed:{context['task_instance'].task_id}")


@dag(dag_id="e08_resilience", schedule=None, start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
     catchup=False, tags=["airlab", "advanced", "resilience"], doc_md=__doc__)
def e08_resilience():
    @task(retries=3, retry_delay=timedelta(seconds=2))
    def flaky():
        n = get_current_context()["ti"].try_number
        _append("e08_attempts.log", f"try={n}")
        if n <= 2:
            raise RuntimeError(f"transient failure on try {n}")
        return n

    @task(retries=1, retry_delay=timedelta(seconds=1), on_failure_callback=_on_failure)
    def always_fail():
        raise RuntimeError("permanent failure")

    @task
    def downstream(_):
        return 1

    @task.branch
    def pick():
        return "path_a"

    @task
    def path_a():
        return "a"

    @task
    def path_b():
        return "b"

    @task(trigger_rule="none_failed_min_one_success")
    def join():
        return "joined"

    @task(trigger_rule="all_done")
    def cleanup():
        return "cleaned"

    f, af = flaky(), always_fail()
    downstream(af)
    b = pick()
    a1, b1 = path_a(), path_b()
    b >> [a1, b1]
    [a1, b1] >> join()
    [f, af] >> cleanup()


dag_e08_resilience = e08_resilience()
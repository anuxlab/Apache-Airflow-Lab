"""E10 (research): chain of K no-op Python tasks. total_time/K ~ scheduling latency per hop
(scheduler loop + executor queue + task process start). Env: AIRLAB_CHAIN_K."""
# airflow dag file: this comment keeps the words 'airflow' and 'dag' in the file so
# Airflow's safe-mode discovery does not skip it (we also disable safe mode in CI).
import os
from datetime import datetime, timezone

from airlab.compat import dag, task

K = int(os.environ.get("AIRLAB_CHAIN_K", "20"))


def _noop() -> int:
    return 1


@dag(dag_id="e10_chain_latency", schedule=None, start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
     catchup=False, tags=["airlab", "research", "benchmark"], doc_md=__doc__)
def e10_chain_latency():
    prev = None
    for i in range(K):
        t = task(task_id=f"hop_{i:03d}")(_noop)()
        if prev is not None:
            prev >> t
        prev = t


dag_e10_chain_latency = e10_chain_latency()
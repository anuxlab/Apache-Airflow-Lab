"""E07 (advanced): (a) catchup over a bounded date range, (b) asset/dataset-driven scheduling.

Observe-and-document experiment: logical_date / data-interval semantics differ between
Airflow 2.x and 3.x, so we RECORD behaviour (runs created, logical dates) rather than assert a count.
"""
# airflow dag file: this comment keeps the words 'airflow' and 'dag' in the file so
# Airflow's safe-mode discovery does not skip it (we also disable safe mode in CI).
import os
from datetime import datetime, timezone
from pathlib import Path

from airlab.compat import current_ds, dag, get_current_context, make_asset, task

DATA = Path(os.environ.get("AIRLAB_DATA_DIR", "/tmp/airlab-data"))
ASSET = make_asset("e07_orders_daily")
START = datetime(2025, 1, 1, tzinfo=timezone.utc)


@dag(dag_id="e07_catchup_demo", schedule="@daily", start_date=START,
     end_date=datetime(2025, 1, 5, tzinfo=timezone.utc), catchup=True, max_active_runs=2,
     tags=["airlab", "advanced", "scheduling"])
def e07_catchup_demo():
    @task
    def stamp():
        ds = current_ds()
        DATA.mkdir(parents=True, exist_ok=True)
        with open(DATA / "e07_catchup.log", "a") as f:
            f.write(f"{ds}\n")
        return ds

    stamp()


@dag(dag_id="e07_asset_producer", schedule=None, start_date=START, catchup=False,
     tags=["airlab", "advanced", "scheduling"])
def e07_asset_producer():
    @task(outlets=[ASSET])
    def publish():
        print("publishing asset")
        return 1

    publish()


@dag(dag_id="e07_asset_consumer", schedule=[ASSET], start_date=START, catchup=False,
     tags=["airlab", "advanced", "scheduling"])
def e07_asset_consumer():
    @task
    def consume():
        ctx = get_current_context()
        print("consumer run_type:", getattr(ctx["dag_run"], "run_type", None))

    consume()


dag_e07_catchup_demo = e07_catchup_demo()
dag_e07_asset_producer = e07_asset_producer()
dag_e07_asset_consumer = e07_asset_consumer()
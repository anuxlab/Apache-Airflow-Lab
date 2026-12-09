"""E03 (intermediate): realistic ETL — extract -> transform -> quality gate -> idempotent load.

Principles: pass file PATHS through XCom (never big data), business logic in airlab.etl,
non-retryable failures use AirflowFailException, load is a delete-write partition.
Knobs (env): AIRLAB_ETL_ROWS, AIRLAB_ETL_DIRTY, AIRLAB_ETL_MAX_REJECT, AIRLAB_ETL_SEED.
"""
# airflow dag file: this comment keeps the words 'airflow' and 'dag' in the file so
# Airflow's safe-mode discovery does not skip it (we also disable safe mode in CI).
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airlab import etl
from airlab.compat import AirflowFailException, current_ds, dag, task

DATA = Path(os.environ.get("AIRLAB_DATA_DIR", "/tmp/airlab-data"))


@dag(
    dag_id="e03_etl_orders",
    schedule=None,
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-platform", "retries": 1, "retry_delay": timedelta(seconds=1)},
    tags=["airlab", "intermediate", "etl"],
    doc_md=__doc__,
)
def e03_etl_orders():
    @task
    def extract() -> str:
        ds = current_ds()
        rows = etl.generate_orders(int(os.environ.get("AIRLAB_ETL_ROWS", "1000")), ds,
                                   int(os.environ.get("AIRLAB_ETL_SEED", "42")),
                                   float(os.environ.get("AIRLAB_ETL_DIRTY", "0.02")))
        return str(etl.write_csv(DATA / "raw" / f"orders_{ds}.csv", rows))

    @task
    def transform(raw_path: str) -> dict:
        ds = current_ds()
        res = etl.transform(etl.read_csv(Path(raw_path)))
        out = DATA / "clean" / f"orders_{ds}.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(res.clean))
        return {"clean_path": str(out), "total": res.total, "rejects": res.rejects,
                "reject_rate": res.reject_rate}

    @task
    def quality_gate(meta: dict) -> dict:
        res = etl.TransformResult(total=meta["total"], rejects=meta["rejects"])
        res.clean = [None] * (meta["total"] - sum(meta["rejects"].values()))
        try:
            etl.validate(res, float(os.environ.get("AIRLAB_ETL_MAX_REJECT", "0.2")))
        except etl.DataQualityError as e:
            raise AirflowFailException(str(e))  # retrying bad data is pointless
        return meta

    @task
    def load(meta: dict) -> int:
        ds = current_ds()
        rows = json.loads(Path(meta["clean_path"]).read_text())
        return etl.load_sqlite(DATA / "warehouse.db", ds, rows)

    @task
    def report(n: int) -> None:
        print(f"loaded_rows={n}")

    report(load(quality_gate(transform(extract()))))


dag_e03_etl_orders = e03_etl_orders()
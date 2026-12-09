# Intentionally broken: dependency cycle. Used to prove the quality gate catches it.
from datetime import datetime, timezone
from airlab.compat import DAG, EmptyOperator

with DAG("broken_cycle", start_date=datetime(2024, 1, 1, tzinfo=timezone.utc), schedule=None) as dag:
    a, b = EmptyOperator(task_id="a"), EmptyOperator(task_id="b")
    a >> b >> a

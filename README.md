# Airflow Lab — benchmarks & design principles on GitHub Free Actions

10 experiments (beginner → research) for **Apache Airflow**, each in its own manual (`workflow_dispatch`)
workflow with matrix parallelism. Every run writes JSON results, a Markdown **job summary draft**, and an artifact.
Workflow `99` consolidates everything into one report.

| Workflow | Experiment | Level |
|---|---|---|
| 00-env-smoke | E00 CLI cost, E01 hello DAG | Beginner |
| 01-dag-quality | E02 pytest DAG gates | Beginner |
| 02-etl-idempotency | E03 ETL + DQ gate + idempotent load | Intermediate |
| 03-dynamic-mapping-scale | E04 mapped vs static fan-out | Intermediate |
| 04-parse-benchmark | E05 parse time vs #DAGs/#tasks/top-level I/O | Intermediate |
| 05-executor-parallelism | E06 LocalExecutor × SQLite/Postgres | Advanced |
| 06-scheduling-semantics | E07 catchup & asset scheduling | Advanced |
| 07-resilience | E08 retries/branch/trigger rules/callbacks | Advanced |
| 08-celery-multiworker | E09 Celery topology | Advanced |
| 09-research-scheduler-latency | E10 scheduler idle-sleep vs hop latency | Research |
| 99-aggregate-report | Consolidated report | — |

## Run
GitHub → **Actions** → pick a workflow → **Run workflow** (inputs have defaults).
Locally: `./scripts/local_quickstart.sh 3.4.0 3.11`.

## Layout
`airlab/` shared lib (compat, bench schema, ETL, DAG factory) · `dags/` experiment DAGs · `harness/` runners ·
`tests/` pytest gates · `.github/actions/setup-airflow` reusable install action · `.github/workflows/` experiments.

## Status / honesty note
Workflows were authored and statically checked (YAML parse, Python compile, ETL unit tests) but **not executed against a live
Airflow install** (authoring sandbox had no network). Expect to fix small CLI/version differences on first run; failures
upload logs as artifacts. See wiki page *Risks & Limitations*.

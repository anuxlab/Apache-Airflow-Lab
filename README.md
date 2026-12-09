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

## Debugging & results
* Every job: **airlab diagnostics** log group → timestamped logs + heartbeats → job-summary draft → artifact (`results/`, incl. service & task logs). Failures add a **🔎 Debug dump**.
* Each experiment workflow commits **successful** results to `docs/results/<workflow>/` (`commit_results` input, default on). Workflow `99` produces `final_results.zip`.
* See the wiki page *Troubleshooting and Run 1 Lessons*.

## Status
Run 1 (first execution on GitHub) failed for 7 harness defects, now fixed — details in the wiki and in `final_results.zip`.
The fixes were validated offline (stub Airflow, real Run 1 results); a live **Run 2** is the real confirmation.

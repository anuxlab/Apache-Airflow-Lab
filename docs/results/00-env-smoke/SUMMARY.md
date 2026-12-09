# E00/E01 — Env smoke & hello DAG

- Generated: 2026-12-09 21:45 UTC
- Workflow run: https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412285979
- Airflow: 3.1.8, 3.4.0 · Python: 3.11.18, 3.12.16
- Runner: Linux (GitHub-hosted, 4 vCPU)
- Cells published: **8**

## Key observations

- E00 af3.1.8-py3.11: `airflow version` median 1.37s.
- E00 af3.1.8-py3.12: `airflow version` median 2.18s.
- E00 af3.4.0-py3.11: `airflow version` median 0.80s.
- E00 af3.4.0-py3.12: `airflow version` median 1.03s.
- E01 af3.1.8-py3.11: hello DAG median 5.53s (net 4.15s).
- E01 af3.1.8-py3.12: hello DAG median 8.55s (net 6.32s).
- E01 af3.4.0-py3.11: hello DAG median 7.39s (net 6.60s).
- E01 af3.4.0-py3.12: hello DAG median 8.77s (net 7.76s).

> Numbers come from shared 2-vCPU runners: compare ratios between cells, not absolute values.

## Results

_8 result file(s)_

### e00_cli_startup

| case | status | airflow | wall_seconds_median | wall_seconds_min | wall_seconds_max | runs | expected_failure |
|---|---|---|---|---|---|---|---|
| af3.1.8-py3.11 | ✅ ok | 3.1.8 | 1.366 | 1.352 | 1.369 | 3 | False |
| af3.1.8-py3.12 | ✅ ok | 3.1.8 | 2.184 | 2.141 | 2.211 | 3 | False |
| af3.4.0-py3.11 | ✅ ok | 3.4.0 | 0.803 | 0.782 | 0.811 | 3 | False |
| af3.4.0-py3.12 | ✅ ok | 3.4.0 | 1.031 | 1.006 | 1.040 | 3 | False |

### e01_hello_dag

| case | status | airflow | wall_seconds_median | net_seconds_median | wall_seconds_min | wall_seconds_max | runs | expected_failure | cli_startup_seconds |
|---|---|---|---|---|---|---|---|---|---|
| af3.1.8-py3.11 | ✅ ok | 3.1.8 | 5.527 | 4.153 | 5.451 | 5.655 | 3 | False | 1.374 |
| af3.1.8-py3.12 | ✅ ok | 3.1.8 | 8.549 | 6.317 | 8.376 | 8.579 | 3 | False | 2.232 |
| af3.4.0-py3.11 | ✅ ok | 3.4.0 | 7.394 | 6.600 | 7.366 | 7.538 | 3 | False | 0.794 |
| af3.4.0-py3.12 | ✅ ok | 3.4.0 | 8.771 | 7.757 | 8.727 | 8.823 | 3 | False | 1.014 |


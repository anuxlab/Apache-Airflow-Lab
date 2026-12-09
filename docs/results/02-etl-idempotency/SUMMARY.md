# E03 — ETL, quality gate, idempotency

- Generated: 2026-12-09 21:46 UTC
- Workflow run: https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412334746
- Airflow: 3.4.0 · Python: 3.11.18
- Runner: Linux (GitHub-hosted, 4 vCPU)
- Cells published: **8**

## Key observations

- E03: large-clean 9.3s, medium-clean 8.7s, small-clean 7.1s (each run executed twice; warehouse verified idempotent).
- E03: the quality gate tripped on 50% dirty data with the expected `reject rate` message (non-retryable failure).

> Numbers come from shared 2-vCPU runners: compare ratios between cells, not absolute values.

## Results

_8 result file(s)_

### e03_etl

| case | status | airflow | wall_seconds_median | net_seconds_median | wall_seconds_min | wall_seconds_max | runs | expected_failure | failure_reason_matched | cli_startup_seconds |
|---|---|---|---|---|---|---|---|---|---|---|
| gate-trips | ✅ ok | 3.4.0 | 9.149 | 8.221 | 9.143 | 9.155 | 2 | True | True | 0.928 |
| large-clean | ✅ ok | 3.4.0 | 10.316 | 9.339 | 10.186 | 10.447 | 2 | False |  | 0.977 |
| medium-clean | ✅ ok | 3.4.0 | 9.710 | 8.655 | 9.632 | 9.788 | 2 | False |  | 1.054 |
| small-clean | ✅ ok | 3.4.0 | 7.816 | 7.066 | 7.237 | 8.396 | 2 | False |  | 0.750 |

### e03_verify

| case | status | airflow | expected_rows | actual_rows | duplicates |
|---|---|---|---|---|---|
| gate-trips-nothing-loaded | ✅ ok | 3.4.0 | 0 | 0 | 0 |
| large-clean | ✅ ok | 3.4.0 | 97991 | 97991 | 0 |
| medium-clean | ✅ ok | 3.4.0 | 19606 | 19606 | 0 |
| small-clean | ✅ ok | 3.4.0 | 978 | 978 | 0 |


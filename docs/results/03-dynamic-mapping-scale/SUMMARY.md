# E04 — Dynamic mapping vs static loop

- Generated: 2026-12-09 21:46 UTC
- Workflow run: https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412362404
- Airflow: 3.4.0 · Python: 3.11.18
- Runner: Linux (GitHub-hosted, 4 vCPU)
- Cells published: **6**

## Key observations

- E04 N=10: mapped 7.6s vs static 7.0s (net of CLI start-up).
- E04 N=100: mapped 16.4s vs static 16.3s (net of CLI start-up).
- E04 N=500: mapped 54.8s vs static 46.1s (net of CLI start-up).

> Numbers come from shared 2-vCPU runners: compare ratios between cells, not absolute values.

## Results

_6 result file(s)_

### e04_mapping

| case | status | airflow | wall_seconds_median | net_seconds_median | wall_seconds_min | wall_seconds_max | runs | expected_failure | cli_startup_seconds |
|---|---|---|---|---|---|---|---|---|---|
| mapped-n10 | ✅ ok | 3.4.0 | 8.446 | 7.639 | 8.326 | 8.566 | 2 | False | 0.807 |
| mapped-n100 | ✅ ok | 3.4.0 | 17.277 | 16.373 | 17.270 | 17.284 | 2 | False | 0.905 |
| mapped-n500 | ✅ ok | 3.4.0 | 55.760 | 54.773 | 55.760 | 55.760 | 1 | False | 0.987 |
| static-n10 | ✅ ok | 3.4.0 | 7.799 | 6.965 | 7.737 | 7.861 | 2 | False | 0.834 |
| static-n100 | ✅ ok | 3.4.0 | 17.343 | 16.292 | 17.127 | 17.559 | 2 | False | 1.051 |
| static-n500 | ✅ ok | 3.4.0 | 47.132 | 46.126 | 47.132 | 47.132 | 1 | False | 1.006 |


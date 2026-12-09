# E09 — CeleryExecutor topology

- Generated: 2026-12-09 21:48 UTC
- Workflow run: https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412481527
- Airflow: 3.4.0 · Python: 3.11.18
- Runner: Linux (GitHub-hosted, 4 vCPU)
- Cells published: **4**

## Key observations

- E09: best efficiency **73%** (1w-x4, peak concurrency 4); worst 49% (2w-x8).
- E09: mean per-task overhead beyond the sleep = 1.12s.

> Numbers come from shared 2-vCPU runners: compare ratios between cells, not absolute values.

## Results

_4 result file(s)_

### e09_celery

| case | status | airflow | dagrun_seconds | ideal_seconds | efficiency | peak_concurrency | overhead_per_task_seconds | tasks_success | run_state | wall_seconds | tasks_total |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1w-x4 | ✅ ok | 3.4.0 | 82.484 | 60.000 | 0.727 | 4 | 0.642 | 48 | success | 89.384 | 48 |
| 2w-x2 | ✅ ok | 3.4.0 | 89.204 | 60.000 | 0.673 | 4 | 0.698 | 48 | success | 96.411 | 48 |
| 2w-x8 | ✅ ok | 3.4.0 | 30.528 | 15.000 | 0.491 | 16 | 2.425 | 48 | success | 37.225 | 48 |
| 4w-x1 | ✅ ok | 3.4.0 | 83.491 | 60.000 | 0.719 | 4 | 0.697 | 48 | success | 90.311 | 48 |


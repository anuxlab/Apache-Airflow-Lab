# E06 — LocalExecutor parallelism × metadata DB

- Generated: 2026-12-09 21:47 UTC
- Workflow run: https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412409520
- Airflow: 3.4.0 · Python: 3.11.18
- Runner: Linux (GitHub-hosted, 4 vCPU)
- Cells published: **6**

## Key observations

- E06: best efficiency **65%** (sqlite-p4, peak concurrency 4); worst 36% (postgres-p32).
- E06: mean per-task overhead beyond the sleep = 1.94s.

> Numbers come from shared 2-vCPU runners: compare ratios between cells, not absolute values.

## Results

_6 result file(s)_

### e06_parallel

| case | status | airflow | dagrun_seconds | ideal_seconds | efficiency | peak_concurrency | overhead_per_task_seconds | tasks_success | run_state | wall_seconds | tasks_total |
|---|---|---|---|---|---|---|---|---|---|---|---|
| postgres-p16 | ✅ ok | 3.4.0 | 42.036 | 20.000 | 0.476 | 16 | 1.413 | 64 | success | 47.192 | 64 |
| postgres-p32 | ✅ ok | 3.4.0 | 27.742 | 10.000 | 0.360 | 32 | 3.986 | 64 | success | 33.605 | 64 |
| postgres-p4 | ✅ ok | 3.4.0 | 127.1 | 80.000 | 0.630 | 4 | 0.416 | 64 | success | 132.6 | 64 |
| sqlite-p16 | ✅ ok | 3.4.0 | 33.817 | 20.000 | 0.591 | 16 | 1.718 | 64 | success | 40.515 | 64 |
| sqlite-p32 | ✅ ok | 3.4.0 | 26.507 | 10.000 | 0.377 | 32 | 3.584 | 64 | success | 32.863 | 64 |
| sqlite-p4 | ✅ ok | 3.4.0 | 122.7 | 80.000 | 0.652 | 4 | 0.514 | 64 | success | 129.2 | 64 |


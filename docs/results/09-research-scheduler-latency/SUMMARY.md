# E10 — Scheduler tuning vs latency

- Generated: 2026-12-09 21:48 UTC
- Workflow run: https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412502818
- Airflow: 3.4.0 · Python: 3.11.18
- Runner: Linux (GitHub-hosted, 4 vCPU)
- Cells published: **3**

## Key observations

- E10 per-hop gap by scheduler_idle_sleep_time: 0.1s → mean 0.22s / p95 0.25s; 1s → mean 0.87s / p95 1.09s; 5s → mean 3.43s / p95 5.10s

> Numbers come from shared 2-vCPU runners: compare ratios between cells, not absolute values.

## Results

_3 result file(s)_

### e10_latency

| case | status | airflow | dagrun_seconds | mean_gap_seconds | p95_gap_seconds | run_state | hops | seconds_per_hop | median_gap_seconds | max_gap_seconds |
|---|---|---|---|---|---|---|---|---|---|---|
| LocalExecutor-idle0.1 | ✅ ok | 3.4.0 | 9.526 | 0.215 | 0.248 | success | 20 | 0.476 | 0.218 | 0.253 |
| LocalExecutor-idle1 | ✅ ok | 3.4.0 | 23.092 | 0.868 | 1.090 | success | 20 | 1.155 | 0.985 | 1.172 |
| LocalExecutor-idle5 | ✅ ok | 3.4.0 | 75.854 | 3.425 | 5.098 | success | 20 | 3.793 | 4.590 | 5.218 |


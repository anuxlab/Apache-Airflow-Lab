# E02 — DAG quality gates

- Generated: 2026-12-09 21:44 UTC
- Workflow run: https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412311679
- Airflow: 3.4.0 · Python: 3.11.18, 3.12.16
- Runner: Linux (GitHub-hosted, 4 vCPU)
- Cells published: **2**

## Key observations

- E02 py3.11: all quality gates passed in 2.10s.
- E02 py3.12: all quality gates passed in 2.63s.

> Numbers come from shared 2-vCPU runners: compare ratios between cells, not absolute values.

## Results

_2 result file(s)_

### e02_quality_gate

| case | status | airflow | wall_seconds_median | wall_seconds_min | wall_seconds_max | runs | expected_failure |
|---|---|---|---|---|---|---|---|
| py3.11 | ✅ ok | 3.4.0 | 2.101 | 1.888 | 2.313 | 2 | False |
| py3.12 | ✅ ok | 3.4.0 | 2.632 | 2.573 | 2.691 | 2 | False |


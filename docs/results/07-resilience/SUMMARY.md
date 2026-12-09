# E08 — Resilience patterns

- Generated: 2026-12-09 21:46 UTC
- Workflow run: https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412456261
- Airflow: 3.1.8, 3.4.0 · Python: 3.11.18
- Runner: Linux (GitHub-hosted, 4 vCPU)
- Cells published: **2**

## Key observations

- E08 @ 3.1.8: flaky task needed 3 attempts; states {'flaky': 'success', 'always_fail': 'failed', 'downstream': 'upstream_failed', 'pick': 'success', 'path_a': 'success', 'path_b': 'skipped', 'join': 'success', 'cleanup': 'success'}.
- E08 @ 3.4.0: flaky task needed 3 attempts; states {'always_fail': 'failed', 'path_b': 'skipped', 'pick': 'success', 'path_a': 'success', 'join': 'success', 'cleanup': 'success', 'flaky': 'success', 'downstream': 'upstream_failed'}.

> Numbers come from shared 2-vCPU runners: compare ratios between cells, not absolute values.

## Results

_2 result file(s)_

### e08_resilience

| case | status | airflow | run_state | flaky_attempts | failure_callback_fired |
|---|---|---|---|---|---|
| af3.1.8 | ✅ ok | 3.1.8 | failed | 3 | True |
| af3.4.0 | ✅ ok | 3.4.0 | failed | 3 | True |


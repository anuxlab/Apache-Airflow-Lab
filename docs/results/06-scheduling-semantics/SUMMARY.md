# E07 — Catchup & asset-driven scheduling

- Generated: 2026-12-09 21:53 UTC
- Workflow run: https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48413900457
- Airflow: 3.1.8, 3.4.0 · Python: 3.11.18
- Runner: Linux (GitHub-hosted, 4 vCPU)
- Cells published: **4**

## Key observations

- E07 asset @ 3.1.8: producer→consumer 10.6s, consumer run_type `asset_triggered`.
- E07 asset @ 3.4.0: producer→consumer 9.5s, consumer run_type `asset_triggered`.
- E07 catchup @ 3.1.8: 5 runs, run types {'scheduled': 5}, logical dates ['2025-01-01 00:00:00+00:00', '2025-01-02 00:00:00+00:00', '2025-01-03 00:00:00+00:00', '2025-01-04 00:00:00+00:00', '2025-01-05 00:00:00+00:00'].
- E07 catchup @ 3.4.0: 5 runs, run types {'scheduled': 5}, logical dates ['2025-01-01 00:00:00+00:00', '2025-01-02 00:00:00+00:00', '2025-01-03 00:00:00+00:00', '2025-01-04 00:00:00+00:00', '2025-01-05 00:00:00+00:00'].

> Numbers come from shared 2-vCPU runners: compare ratios between cells, not absolute values.

## Results

_4 result file(s)_

### e07_asset

| case | status | airflow | runs_observed | producer_seconds | producer_to_consumer_seconds | consumer_state | consumer_run_type |
|---|---|---|---|---|---|---|---|
| af3.1.8-asset | ✅ ok | 3.1.8 | 1 | 8.572 | 10.574 | success | asset_triggered |
| af3.4.0-asset | ✅ ok | 3.4.0 | 1 | 9.548 | 9.548 | success | asset_triggered |

### e07_catchup

| case | status | airflow | runs_observed | runs_success | distinct_ds_stamped |
|---|---|---|---|---|---|
| af3.1.8-catchup | ✅ ok | 3.1.8 | 5 | 5 | 5 |
| af3.4.0-catchup | ✅ ok | 3.4.0 | 5 | 5 | 5 |


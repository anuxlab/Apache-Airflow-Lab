## Airflow Lab — successful cells (2026-12-09)

_5 result file(s)_

### e00_cli_startup

| case | status | airflow | wall_seconds_median | wall_seconds_min | wall_seconds_max | runs | expected_failure |
|---|---|---|---|---|---|---|---|
| af3.1.8-py3.11 | ✅ ok | 3.1.8 | 1.367 | 1.317 | 1.417 | 3 | False |
| af3.1.8-py3.12 | ✅ ok | 3.1.8 | 1.417 | 1.417 | 1.468 | 3 | False |
| af3.4.0-py3.11 | ✅ ok | 3.4.0 | 0.715 | 0.715 | 0.766 | 3 | False |
| af3.4.0-py3.12 | ✅ ok | 3.4.0 | 0.866 | 0.866 | 0.916 | 3 | False |

### e03_etl

| case | status | airflow | wall_seconds_median | net_seconds_median | wall_seconds_min | wall_seconds_max | runs | expected_failure | cli_startup_seconds |
|---|---|---|---|---|---|---|---|---|---|
| gate-trips | ✅ ok | 3.4.0 | 1.643 | 0.677 | 1.618 | 1.668 | 2 | True | 0.966 |


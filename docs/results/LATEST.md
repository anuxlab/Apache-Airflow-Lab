## Airflow Lab — successful cells (2026-12-09)

_55 result file(s)_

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

### e02_quality_gate

| case | status | airflow | wall_seconds_median | wall_seconds_min | wall_seconds_max | runs | expected_failure |
|---|---|---|---|---|---|---|---|
| py3.11 | ✅ ok | 3.4.0 | 2.101 | 1.888 | 2.313 | 2 | False |
| py3.12 | ✅ ok | 3.4.0 | 2.632 | 2.573 | 2.691 | 2 | False |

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

### e04_mapping

| case | status | airflow | wall_seconds_median | net_seconds_median | wall_seconds_min | wall_seconds_max | runs | expected_failure | cli_startup_seconds |
|---|---|---|---|---|---|---|---|---|---|
| mapped-n10 | ✅ ok | 3.4.0 | 8.446 | 7.639 | 8.326 | 8.566 | 2 | False | 0.807 |
| mapped-n100 | ✅ ok | 3.4.0 | 17.277 | 16.373 | 17.270 | 17.284 | 2 | False | 0.905 |
| mapped-n500 | ✅ ok | 3.4.0 | 55.760 | 54.773 | 55.760 | 55.760 | 1 | False | 0.987 |
| static-n10 | ✅ ok | 3.4.0 | 7.799 | 6.965 | 7.737 | 7.861 | 2 | False | 0.834 |
| static-n100 | ✅ ok | 3.4.0 | 17.343 | 16.292 | 17.127 | 17.559 | 2 | False | 1.051 |
| static-n500 | ✅ ok | 3.4.0 | 47.132 | 46.126 | 47.132 | 47.132 | 1 | False | 1.006 |

### e05_parse

| case | status | airflow | load_seconds_median | dags_per_sec | tasks_per_sec | import_errors | load_seconds_first | load_seconds_max | dags_loaded | total_tasks | loader |
|---|---|---|---|---|---|---|---|---|---|---|---|
| d10-t5-lean | ✅ ok | 3.4.0 | 0.014 | 713.9 | 3569.5 | 0 | 0.081 | 0.081 | 10 | 50 | dagbag |
| d10-t5-toplevel_io | ✅ ok | 3.4.0 | 0.212 | 47.255 | 236.3 | 0 | 0.269 | 0.269 | 10 | 50 | dagbag |
| d10-t50-lean | ✅ ok | 3.4.0 | 0.057 | 175.8 | 8788.5 | 0 | 0.170 | 0.170 | 10 | 500 | dagbag |
| d10-t50-toplevel_io | ✅ ok | 3.4.0 | 0.275 | 36.369 | 1818.5 | 0 | 0.347 | 0.347 | 10 | 500 | dagbag |
| d100-t5-lean | ✅ ok | 3.4.0 | 0.106 | 943.1 | 4715.4 | 0 | 0.204 | 0.204 | 100 | 500 | dagbag |
| d100-t5-toplevel_io | ✅ ok | 3.4.0 | 2.176 | 45.950 | 229.7 | 0 | 2.235 | 2.235 | 100 | 500 | dagbag |
| d100-t50-lean | ✅ ok | 3.4.0 | 0.511 | 195.8 | 9788.3 | 0 | 0.465 | 0.535 | 100 | 5000 | dagbag |
| d100-t50-toplevel_io | ✅ ok | 3.4.0 | 2.736 | 36.556 | 1827.8 | 0 | 2.715 | 2.767 | 100 | 5000 | dagbag |
| d500-t5-lean | ✅ ok | 3.4.0 | 0.599 | 834.5 | 4172.5 | 0 | 0.599 | 0.634 | 500 | 2500 | dagbag |
| d500-t5-toplevel_io | ✅ ok | 3.4.0 | 10.640 | 46.992 | 235.0 | 0 | 10.640 | 10.655 | 500 | 2500 | dagbag |
| d500-t50-lean | ✅ ok | 3.4.0 | 2.094 | 238.8 | 11939.6 | 0 | 2.076 | 2.615 | 500 | 25000 | dagbag |
| d500-t50-toplevel_io | ✅ ok | 3.4.0 | 12.903 | 38.750 | 1937.5 | 0 | 12.849 | 13.127 | 500 | 25000 | dagbag |

### e06_parallel

| case | status | airflow | dagrun_seconds | ideal_seconds | efficiency | peak_concurrency | overhead_per_task_seconds | tasks_success | run_state | wall_seconds | tasks_total |
|---|---|---|---|---|---|---|---|---|---|---|---|
| postgres-p16 | ✅ ok | 3.4.0 | 42.036 | 20.000 | 0.476 | 16 | 1.413 | 64 | success | 47.192 | 64 |
| postgres-p32 | ✅ ok | 3.4.0 | 27.742 | 10.000 | 0.360 | 32 | 3.986 | 64 | success | 33.605 | 64 |
| postgres-p4 | ✅ ok | 3.4.0 | 127.1 | 80.000 | 0.630 | 4 | 0.416 | 64 | success | 132.6 | 64 |
| sqlite-p16 | ✅ ok | 3.4.0 | 33.817 | 20.000 | 0.591 | 16 | 1.718 | 64 | success | 40.515 | 64 |
| sqlite-p32 | ✅ ok | 3.4.0 | 26.507 | 10.000 | 0.377 | 32 | 3.584 | 64 | success | 32.863 | 64 |
| sqlite-p4 | ✅ ok | 3.4.0 | 122.7 | 80.000 | 0.652 | 4 | 0.514 | 64 | success | 129.2 | 64 |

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

### e08_resilience

| case | status | airflow | run_state | flaky_attempts | failure_callback_fired |
|---|---|---|---|---|---|
| af3.1.8 | ✅ ok | 3.1.8 | failed | 3 | True |
| af3.4.0 | ✅ ok | 3.4.0 | failed | 3 | True |

### e09_celery

| case | status | airflow | dagrun_seconds | ideal_seconds | efficiency | peak_concurrency | overhead_per_task_seconds | tasks_success | run_state | wall_seconds | tasks_total |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1w-x4 | ✅ ok | 3.4.0 | 82.484 | 60.000 | 0.727 | 4 | 0.642 | 48 | success | 89.384 | 48 |
| 2w-x2 | ✅ ok | 3.4.0 | 89.204 | 60.000 | 0.673 | 4 | 0.698 | 48 | success | 96.411 | 48 |
| 2w-x8 | ✅ ok | 3.4.0 | 30.528 | 15.000 | 0.491 | 16 | 2.425 | 48 | success | 37.225 | 48 |
| 4w-x1 | ✅ ok | 3.4.0 | 83.491 | 60.000 | 0.719 | 4 | 0.697 | 48 | success | 90.311 | 48 |

### e10_latency

| case | status | airflow | dagrun_seconds | mean_gap_seconds | p95_gap_seconds | run_state | hops | seconds_per_hop | median_gap_seconds | max_gap_seconds |
|---|---|---|---|---|---|---|---|---|---|---|
| LocalExecutor-idle0.1 | ✅ ok | 3.4.0 | 9.526 | 0.215 | 0.248 | success | 20 | 0.476 | 0.218 | 0.253 |
| LocalExecutor-idle1 | ✅ ok | 3.4.0 | 23.092 | 0.868 | 1.090 | success | 20 | 1.155 | 0.985 | 1.172 |
| LocalExecutor-idle5 | ✅ ok | 3.4.0 | 75.854 | 3.425 | 5.098 | success | 20 | 3.793 | 4.590 | 5.218 |


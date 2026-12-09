# E05 — DAG parse-time benchmark

- Generated: 2026-12-09 21:46 UTC
- Workflow run: https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412386317
- Airflow: 3.4.0 · Python: 3.11.18
- Runner: Linux (GitHub-hosted, 4 vCPU)
- Cells published: **12**

## Key observations

- E05 10 DAGs × 5 tasks: top-level I/O parse = 0.21s vs lean 0.01s (**+0.20s, ×15.1**)
- E05 10 DAGs × 50 tasks: top-level I/O parse = 0.27s vs lean 0.06s (**+0.22s, ×4.8**)
- E05 100 DAGs × 5 tasks: top-level I/O parse = 2.18s vs lean 0.11s (**+2.07s, ×20.5**)
- E05 100 DAGs × 50 tasks: top-level I/O parse = 2.74s vs lean 0.51s (**+2.22s, ×5.4**)
- E05 500 DAGs × 5 tasks: top-level I/O parse = 10.64s vs lean 0.60s (**+10.04s, ×17.8**)
- E05 500 DAGs × 50 tasks: top-level I/O parse = 12.90s vs lean 2.09s (**+10.81s, ×6.2**)

> Numbers come from shared 2-vCPU runners: compare ratios between cells, not absolute values.

## Results

_12 result file(s)_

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


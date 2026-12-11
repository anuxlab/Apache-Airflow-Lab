# Apache Airflow Lab

**A reproducible, benchmark-driven engineering study of Apache Airflow — from a first DAG to executor topology and scheduler tuning — executed entirely on free GitHub Actions runners.**

> **Purpose.** An open, evidence-based **knowledge base and experiment suite for Apache Airflow**: concepts from first principles to advanced scaling and tuning, ten reproducible experiments that test those concepts on free CI infrastructure, and sourced industry case studies. It answers concrete engineering questions with *measured evidence* rather than opinion, and documents what went wrong along the way. It is written for learners (first DAG), practitioners (production trade-offs) and researchers (hypotheses, threats to validity, open questions).
>
> 📚 **Full documentation (wiki):** [Home](https://github.com/anuxlab/Apache-Airflow-Lab/wiki) · [Architecture](https://github.com/anuxlab/Apache-Airflow-Lab/wiki/Airflow-Architecture) · [Results Overview](https://github.com/anuxlab/Apache-Airflow-Lab/wiki/Results-Overview) · [Industry Adoption](https://github.com/anuxlab/Apache-Airflow-Lab/wiki/Industry-Adoption-and-Case-Studies) · [Airflow vs Alternatives](https://github.com/anuxlab/Apache-Airflow-Lab/wiki/When-to-Choose-Airflow-and-Alternatives) · [Numericals Workbook](https://github.com/anuxlab/Apache-Airflow-Lab/wiki/Numericals-Workbook)

---

## Contents
1. [Summary of findings](#1-summary-of-findings)
2. [Experiment catalogue](#2-experiment-catalogue)
3. [Results and interpretation](#3-results-and-interpretation)
4. [What this means in real systems](#4-what-this-means-in-real-systems)
5. [Architecture and repository layout](#5-architecture-and-repository-layout)
6. [Quick start — commands](#6-quick-start--commands)
7. [Observability and debugging](#7-observability-and-debugging)
8. [Method, assumptions and threats to validity](#8-method-assumptions-and-threats-to-validity)
9. [Provenance and reproducibility](#9-provenance-and-reproducibility)
10. [Roadmap](#10-roadmap)
11. [Skills demonstrated](#11-skills-demonstrated)

---

## 1. Summary of findings

All figures below come from the committed result archives in [`docs/results/`](docs/results) (10 workflows, 55 result cells, run on 2026-12-09, Airflow 3.1.8 and 3.4.0, Python 3.11/3.12, GitHub-hosted Linux runners reporting **4 vCPUs**).

| # | Finding | Evidence | Confidence |
|---|---------|----------|:---:|
| 1 | **Top-level DAG code is a per-file tax.** 20 ms of simulated I/O per file added **+10.0 s** to parsing 500 DAG files (×17.8 over a lean baseline). Lean parsing cost is ≈ **0.9 ms/file + 67 µs/task** (least-squares fit over 6 cells). | E05 | High |
| 2 | **Idempotent, gated ETL is verifiable.** Three partition sizes, each executed twice, produced exactly the expected rows (978 / 19,606 / 97,991) with **0 duplicates**. A 50 %-dirty input was stopped by the quality gate (`reject rate 45.7% > 20%`) with **0 rows loaded**. | E03 | High |
| 3 | **Fixed overhead dominates small pipelines.** ETL cost was ≈ 7.6 s fixed + 18.7 µs per row; 100× more rows added only ≈ 2.3 s. | E03 | Medium |
| 4 | **Dynamic mapping and static fan-out are equivalent at small width; at N = 500 static was 16 % faster in-process** (46.1 s vs 54.8 s). Marginal cost ≈ 78 ms vs 96 ms per task. | E04 | Medium |
| 5 | **Parallel efficiency falls as configured parallelism rises** on a 4-vCPU host: 63–65 % (P=4) → 48–59 % (P=16) → 36–38 % (P=32). Throughput saturated near **2.3–2.4 tasks/s**; per-task start-up overhead grew from ≈ 0.4 s to ≈ 4 s. | E06 | Medium |
| 6 | **SQLite did not fail** under this short-task workload and was within noise of (or ahead of) a Postgres service container. This does *not* overturn the guidance to use a production database; see [limits](#8-method-assumptions-and-threats-to-validity). | E06 | Medium |
| 7 | **Celery topology is neutral on one machine.** At equal slot counts, 1×4, 2×2 and 4×1 workers reached 67–73 % efficiency; 16 slots matched LocalExecutor throughput (1.57 vs 1.52 tasks/s). Celery's value is horizontal scale, not single-host speed. | E09 | Medium |
| 8 | **Scheduler idle-sleep sets the latency floor of dependent tasks.** Mean gap between chained tasks ≈ **0.18 s + 0.65 × idle-sleep**; reducing the setting from 5 s to 0.1 s cut a 20-task chain from 75.9 s to 9.5 s (**8.0×**). The *idle/2* hypothesis was **refuted** (slope 0.65, not 0.5). | E10 | Medium |
| 9 | **Scheduling semantics were identical on 3.1.8 and 3.4.0** for the tested configuration: catch-up produced 5 `scheduled` runs (2025-01-01…05, 00:00 UTC); an asset update triggered the consumer (`asset_triggered`). | E07 | High |
| 10 | **Failure-handling patterns behave as designed**: flaky task succeeded on attempt 3, permanent failure propagated as `upstream_failed`, the skipped branch did not block the join, cleanup ran (`all_done`), the failure callback fired. | E08 | High |

> [!NOTE]
> Cells were executed once (E00–E04 repeat 2–3×). Treat absolute numbers as indicative of a shared 4-vCPU runner; compare **ratios between cells**. Hypotheses marked *Medium* are supported by one observation per cell.

---

## 2. Experiment catalogue

Every experiment is a **manually dispatched workflow** (`workflow_dispatch`) with its own matrix, so each question can be rerun, resized and compared independently.

| ID | Level | Engineering question | Workflow | Matrix (cells) |
|----|-------|----------------------|----------|----------------|
| E00 | Beginner | What is the CLI start-up cost per version/Python? | [`00-env-smoke`](.github/workflows/00-env-smoke.yml) | 2 Airflow × 2 Python (4) |
| E01 | Beginner | Does a minimal TaskFlow DAG run end-to-end, and at what cost? | `00-env-smoke` | same (4) |
| E02 | Beginner | Can DAG quality be enforced in CI before deployment? | [`01-dag-quality`](.github/workflows/01-dag-quality.yml) | 2 Python (2) · 38 tests each |
| E03 | Intermediate | Is an ETL load idempotent, and does a quality gate stop bad data? | [`02-etl-idempotency`](.github/workflows/02-etl-idempotency.yml) | 3 sizes + 1 gate case (4) |
| E04 | Intermediate | Dynamic task mapping vs static fan-out — cost curve? | [`03-dynamic-mapping-scale`](.github/workflows/03-dynamic-mapping-scale.yml) | N∈{10,100,500} × 2 (6) |
| E05 | Intermediate | How does DAG-file design affect parse time? | [`04-parse-benchmark`](.github/workflows/04-parse-benchmark.yml) | DAGs{10,100,500} × tasks{5,50} × style{lean, top-level I/O} (12) |
| E06 | Advanced | LocalExecutor scaling and metadata-DB choice | [`05-executor-parallelism`](.github/workflows/05-executor-parallelism.yml) | DB{sqlite,postgres} × P{4,16,32} (6) |
| E07 | Advanced | Catch-up / data-interval and asset-driven scheduling semantics | [`06-scheduling-semantics`](.github/workflows/06-scheduling-semantics.yml) | 2 Airflow × {catchup, asset} (4) |
| E08 | Advanced | Retries, branching, trigger rules, callbacks | [`07-resilience`](.github/workflows/07-resilience.yml) | 2 Airflow (2) |
| E09 | Advanced | CeleryExecutor worker topology (Postgres + Redis) | [`08-celery-multiworker`](.github/workflows/08-celery-multiworker.yml) | 1w×4, 2w×2, 4w×1, 2w×8 (4) |
| E10 | Research | Does `scheduler_idle_sleep_time` govern per-task latency? | [`09-research-scheduler-latency`](.github/workflows/09-research-scheduler-latency.yml) | idle ∈ {0.1, 1, 5} s (3) |
| — | — | Consolidation, `final_results.zip`, success-only report | [`99-aggregate-report`](.github/workflows/99-aggregate-report.yml) | — |

---

## 3. Results and interpretation

### E00 / E01 — Environment and hello-world (beginner)
| Airflow | Python | `airflow version` (s) | Hello DAG, net (s) |
|---|---|---:|---:|
| 3.1.8 | 3.11 | 1.37 | 4.15 |
| 3.1.8 | 3.12 | 2.18 | 6.32 |
| 3.4.0 | 3.11 | **0.80** | 6.60 |
| 3.4.0 | 3.12 | 1.03 | 7.76 |

*Reading.* CLI start-up is ≈ 40 % faster on 3.4.0, yet the in-process DAG run (`dag.test()`) is slower on 3.4.0 — start-up cost and execution cost move independently, which is why every later experiment subtracts a measured baseline (`net_seconds_median`). Version-to-version differences of a few hundred milliseconds are within runner variance; the pattern, not the decimals, is the finding.

### E02 — DAG quality gates (beginner)
38 pytest cases pass on Python 3.11 and 3.12 in ≈ 2.1–2.6 s: import errors, tags, retries for ETL DAGs, owner not default, parse budget, **a deliberately broken cycle fixture that must be caught**, and a *discovery guard* asserting that every DAG file yields a DAG. The guard exists because a real defect (Airflow's safe-mode discovery silently skipping files) once hid most DAGs — see [Lessons](#8-method-assumptions-and-threats-to-validity).

### E03 — Idempotent ETL with a quality gate (intermediate)
| Case | Rows in | Clean rows loaded | Duplicates | Net time (s) |
|---|---:|---:|---:|---:|
| small | 1,000 | 978 | 0 | 7.07 |
| medium | 20,000 | 19,606 | 0 | 8.66 |
| large | 100,000 | 97,991 | 0 | 9.34 |
| gate-trips (50 % dirty) | 1,000 | **0** (blocked) | 0 | 8.22 |

Each clean case ran **twice** against the same partition; the verifier compared the warehouse with an independently computed expected count. The gate-trips case must exit with code 1 (*DagRun failed*), must leave the warehouse empty, and failed with `AirflowFailException` — a **non-retryable** error — carrying the reject breakdown (`unknown_currency 128 · non_positive_qty 132 · duplicate_id 76 · missing_price 121`).

*Reading.* Correctness properties (idempotency, gating) are cheap to verify and should be tested explicitly. Throughput is dominated by a ≈ 7.6 s fixed cost, so micro-optimising row-level logic is the wrong first lever.

### E04 — Mapping vs static fan-out (intermediate)
| N | Mapped (s) | Static (s) | Mapped ÷ Static |
|--:|--:|--:|--:|
| 10 | 7.64 | 6.97 | 1.10 |
| 100 | 16.37 | 16.29 | 1.00 |
| 500 | 54.77 | 46.13 | 1.19 |

*Reading.* Up to ~100 tasks the two styles cost the same. The in-process harness does not capture the **parse-time** and **serialised-DAG-size** penalty of generating hundreds of static tasks, nor the benefit of runtime-determined width — choose mapping when the width is data-dependent, static only when it is fixed and small.

### E05 — DAG parse time (intermediate)
| DAG files | Tasks/DAG | Lean (s) | Top-level I/O (s) | Penalty |
|--:|--:|--:|--:|--:|
| 10 | 5 | 0.014 | 0.212 | ×15 |
| 100 | 5 | 0.106 | 2.176 | ×21 |
| 500 | 5 | 0.599 | 10.640 | ×18 |
| 500 | 50 | 2.094 | 12.903 | ×6.2 |

*Reading.* The penalty is **additive per file** (19.8–22.2 ms measured vs 20 ms injected), independent of task count; it is the dominant parse cost for any realistic DAG. Lean parsing throughput reached ≈ 12,000 tasks/s.

### E06 — LocalExecutor parallelism × metadata DB (advanced)
64 sleep-tasks of 5 s each; *efficiency = ideal ÷ observed*, where ideal = ⌈64/P⌉ × 5 s.

| DB | P | DAG run (s) | Efficiency | Peak concurrency | Throughput (tasks/s) | Per-task overhead (s) |
|---|--:|--:|--:|--:|--:|--:|
| Postgres | 4 | 127.1 | 63.0 % | 4 | 0.50 | 0.42 |
| Postgres | 16 | 42.0 | 47.6 % | 16 | 1.52 | 1.41 |
| Postgres | 32 | 27.7 | 36.0 % | 32 | 2.31 | 3.99 |
| SQLite | 4 | 122.7 | 65.2 % | 4 | 0.52 | 0.51 |
| SQLite | 16 | 33.8 | 59.1 % | 16 | 1.89 | 1.72 |
| SQLite | 32 | 26.5 | 37.7 % | 32 | 2.41 | 3.58 |

*Reading.* The configured concurrency was reached (peak = P) but returns diminished sharply: going from P=4 to P=32 (8× more slots) delivered only **4.6×** throughput. The rising per-task overhead is consistent with CPU contention while many task processes start on four cores (a hypothesis to profile, not a diagnosis).

### E07 — Scheduling semantics (advanced)
| Scenario | 3.1.8 | 3.4.0 |
|---|---|---|
| Catch-up, `@daily`, 2025-01-01 → 2025-01-05 | 5 runs, all `scheduled`, logical dates 00:00 UTC, 5 distinct `ds` stamped | identical |
| Asset producer → consumer | consumer `asset_triggered`, success, 10.6 s total (producer 8.6 s) | consumer `asset_triggered`, success, 9.5 s |

*Reading.* For this configuration there was no behavioural drift between minor versions. Asset-triggered consumers completed within the harness's 2-second polling resolution of the producer finishing.

### E08 — Resilience patterns (advanced)
Both versions produced identical task states: `flaky=success` (3 attempts), `always_fail=failed` (callback fired), `downstream=upstream_failed`, `path_a=success`, `path_b=skipped`, `join=success` (`none_failed_min_one_success`), `cleanup=success` (`all_done`); DagRun = `failed` by design.

### E09 — CeleryExecutor topology (advanced)
48 sleep-tasks of 5 s; Postgres metadata DB, Redis broker.

| Topology | Slots | DAG run (s) | Efficiency | Throughput (tasks/s) |
|---|--:|--:|--:|--:|
| 1 worker × 4 | 4 | 82.5 | 72.7 % | 0.58 |
| 2 workers × 2 | 4 | 89.2 | 67.3 % | 0.54 |
| 4 workers × 1 | 4 | 83.5 | 71.9 % | 0.57 |
| 2 workers × 8 | 16 | 30.5 | 49.1 % | 1.57 |

*Reading.* Equal slot counts behave equivalently (spread ≈ 5 points, comparable to runner noise). Sixteen slots reproduce the LocalExecutor throughput on the same host: **a distributed executor cannot beat the hardware it shares**.

### E10 — Scheduler latency (research)
| `scheduler_idle_sleep_time` | Mean gap (s) | p95 gap (s) | 20-task chain (s) | s / hop |
|--:|--:|--:|--:|--:|
| 0.1 | 0.215 | 0.248 | 9.5 | 0.48 |
| 1 | 0.868 | 1.090 | 23.1 | 1.15 |
| 5 | 3.425 | 5.098 | 75.9 | 3.79 |

Linear fit (three points): `gap ≈ 0.18 + 0.65 · idle`. The original hypothesis (`idle/2` plus a constant) was **refuted** — the slope is consistent with slightly more than one scheduler-loop wait per dependent hop. The **cost** side (idle CPU, database load at 0.1 s) was not measured and must be before recommending a change.

---

## 4. What this means in real systems

| Finding | Typical production scenario | Practical guidance |
|---|---|---|
| Top-level code costs ~20 ms/file in our model | Hundreds of DAG files that call APIs, read Variables, or import heavy libraries at import time | Keep DAG files declarative; move I/O into tasks; set a **parse-time budget** in CI (E02) and track `dags/s` |
| Idempotent delete-write load + gate | Daily partitions that must survive retries and backfills; finance/regulatory reporting | Write by partition in one transaction; fail *non-retryably* on data-quality violations; verify with an independent expected count |
| Fixed cost dominates small jobs | Many small hourly pipelines | Reduce per-run overhead (imports, connections) before tuning row throughput |
| Mapping vs static | Per-file / per-tenant / per-partition fan-out | Prefer mapping when width is unknown until runtime; cap and monitor width |
| Efficiency falls with parallelism | Raising `parallelism` to "go faster" on one host | Measure efficiency against ideal; scale **out** (workers/Kubernetes) rather than ever-higher single-host parallelism |
| SQLite survived; Celery ≈ Local on one host | Local development, CI smoke tests | SQLite is acceptable for dev/CI of short tasks; production needs a server database and, for scale, a distributed executor |
| Idle-sleep governs hop latency | Dependency-heavy chains with short tasks (micro-batch, event-driven) | Tune latency knobs deliberately and measure the CPU/DB cost; prefer asset-driven triggering to polling schedules |
| Assets are first-class | Producer/consumer DAGs owned by different teams | Model data dependencies as assets instead of time-aligned cron guesses |
| Resilience patterns | Flaky APIs, partial failures, mandatory cleanup | Retries with delay for transient errors; `all_done` cleanup; `none_failed_min_one_success` joins; alert via callbacks |

*Airflow originated at Airbnb (2014) and is an Apache Software Foundation top-level project; it is widely used for batch data and ML pipelines. This study makes no claims about any specific organisation's deployment.*

---

## 5. Architecture and repository layout

```mermaid
flowchart LR
  A[workflow_dispatch<br/>inputs + matrix] --> B[setup-airflow action<br/>constraints · env · db migrate]
  B --> C[diagnostics<br/>versions · DagBag API · DAG discoverability]
  C --> D{scenario}
  D -->|in-process| E[harness.run_dag_test<br/>dag.test]
  D -->|services| F[harness.bench_executor<br/>api-server · dag-processor · scheduler · workers]
  E --> G[results/*.json + logs]
  F --> G
  G --> H[job-summary draft + artifact]
  H --> I{all cells green?}
  I -->|yes| J[publish job<br/>docs/results/&lt;workflow&gt;/ commit]
  I -->|no| K[nothing committed]
  J --> L[99 aggregate → final_results.zip]
```

```text
.github/
  actions/setup-airflow/      install with official constraints, export env, migrate DB, run diagnostics
  actions/publish-results/    build SUMMARY.md/CSV/raw JSON from successful cells and commit
  workflows/00 … 09, 99       one manual workflow per experiment family
airlab/                       compat.py (version-proof loading) · bench.py (result schema) · etl.py · dag_factory.py · logutil.py
dags/                         experiment DAGs e01 … e10 (8 files, 11 DAGs)
harness/                      time_cmd · run_dag_test · bench_parse · bench_executor · af_observe · verify_etl
                              aggregate · publish_results · diagnose · dump_logs
tests/                        test_dag_quality.py (38 cases) · test_etl_units.py · fixtures/broken_cycle_dag.py
docs/results/                 committed, successful-only summaries per workflow (+ LATEST.md, all.csv)
scripts/local_quickstart.sh   local, Docker-free run of the beginner/intermediate layer
```

**Key design decisions**

| Decision | Rationale |
|---|---|
| Install with the official **constraints files** | Reproducible dependency sets across Airflow versions |
| One `compat` module for API drift | Airflow 3.4 changed the `DagBag` constructor; the loader inspects the signature and falls back to importing DAG files |
| Observe state from the **metadata DB**, not CLI output | CLI formats vary by version; the database is the source of truth |
| Expected-failure tests assert the **reason** (exit code 1 + empty warehouse) | A test that passes on *any* failure proves nothing |
| Business logic in `airlab/etl.py`, not in DAG files | Unit-testable and cheap to parse |
| Publish only after the **whole** experiment succeeds | The repository never contains partial or misleading results |

---

## 6. Quick start — commands

### Run on GitHub (recommended)
1. Fork/clone, enable Actions. 2. **Actions → choose a workflow → Run workflow** (defaults work). 3. Read the job **Summary** tab (draft report) and download the `results-*` artifacts. 4. Successful experiments commit `docs/results/<workflow>/` automatically (toggle `commit_results`). 5. Run **99 · Aggregate report** to obtain the `final_results` artifact.

Suggested order: `00 → 01 → 02 → 03 → 04 → 05 → 06 → 07 → 08 → 09 → 99`.

```bash
# GitHub CLI equivalents
gh workflow run 00-env-smoke.yml -f airflow_versions='["3.1.8","3.4.0"]' -f python_versions='["3.11","3.12"]'
gh workflow run 04-parse-benchmark.yml -f airflow_version=3.4.0 -f dag_counts='[10,100,500]'
gh workflow run 05-executor-parallelism.yml -f airflow_version=3.4.0 -f tasks=64 -f sleep_seconds=5
gh workflow run 08-celery-multiworker.yml -f airflow_version=3.4.0 -f tasks=48
gh workflow run 99-aggregate-report.yml
gh run watch                                   # follow the latest run
gh run download <run-id> -D out --pattern 'results-*'
```

### Run locally (no Docker)
```bash
./scripts/local_quickstart.sh 3.4.0 3.11       # venv + constraints + tests + sample experiments

export PYTHONPATH=$PWD AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags AIRFLOW__CORE__DAG_DISCOVERY_SAFE_MODE=False
pytest tests -v                                              # E02 quality gates + ETL unit tests
python -m harness.run_dag_test --dag-id e03_etl_orders --logical-date 2025-01-01
python -m harness.bench_parse --dags 100 --tasks 50 --style toplevel_io
python -m harness.time_cmd --experiment demo --case x --repeat 3 --baseline -- airflow version
python -m harness.aggregate results --title "My run" --csv out.csv
```

### Scenario harness (real scheduler, API server, optional Celery workers)
```bash
export AIRFLOW__CORE__EXECUTOR=LocalExecutor AIRFLOW__CORE__PARALLELISM=16 \
       AIRLAB_PAR_TASKS=64 AIRLAB_PAR_SLEEP=5 AIRLAB_PAR_PARALLELISM=16
python -m harness.bench_executor parallel --experiment e06_parallel --case demo-p16 \
       --dag-id e06_parallel_sleep --tasks 64 --sleep 5 --parallelism 16
python -m harness.bench_executor catchup  --experiment e07_catchup --case demo
python -m harness.bench_executor chain    --experiment e10_latency --case demo --dag-id e10_chain_latency --tasks 20
```
Postgres is recommended for fidelity; the workflows start it (and Redis for Celery) as service containers.

### Result schema
Each cell writes `results/<experiment>__<case>.json`:
```json
{ "experiment": "e06_parallel", "case": "postgres-p16", "status": "ok",
  "metrics": { "dagrun_seconds": 42.0, "ideal_seconds": 20.0, "efficiency": 0.476, "peak_concurrency": 16 },
  "params": { "db": "postgres", "parallelism": 16 },
  "env": { "airflow": "3.4.0", "python": "3.11.18", "cpu_count": 4, "runner_os": "Linux" } }
```

---

## 7. Observability and debugging

Every job is designed to be diagnosable **without re-running it**:

| Layer | What you get |
|---|---|
| Start of job | *airlab diagnostics* group: package versions, `AIRFLOW__*` configuration (secrets masked), the installed **`DagBag` signature**, per-file *safe-mode visibility*, loaded DAG ids, `airflow db check` |
| During the run | Timestamped, flushed logs; a 15-second **heartbeat** (run state and task-state counts); service-liveness checks; fail-fast DAG-registration timeout (150 s) that prints registered DAGs, import errors and the DAG-processor tail |
| On failure | Collapsible service-log tails, a **Debug dump** with suspicious lines in the job summary, structured `error` + `output_tail` stored in the result JSON |
| After the run | Artifact `results-*` with JSON, `diagnostics.txt`, service logs, and Airflow task logs (packed as `.tar.gz` because run IDs contain `:` which artifact paths forbid) |
| Exit codes (`run_dag_test`) | `0` success · `1` DagRun failed · `3` import errors · `4` DAG not found · `5` harness crash |

---

## 8. Method, assumptions and threats to validity

* **Hardware.** GitHub-hosted runners reported **4 vCPUs** (`os.cpu_count()`), shared and variable. Pipelines, Postgres, Redis, the API server and workers all compete for the same cores.
* **Sample size.** One execution per cell for E05–E10; two to three repeats for E00–E04. No confidence intervals are claimed.
* **Synthetic workloads.** Sleep tasks and generated DAGs isolate scheduling behaviour; real tasks add I/O and CPU variance.
* **Measurement scope.** E04 measures in-process `dag.test()`, not distributed execution or serialisation cost. E06/E09 efficiency includes process start-up. E10 measures latency, not the CPU cost of low idle-sleep values.
* **Scope.** Two Airflow minor versions and one configuration of each feature; results are not claimed to generalise.
* **Reporting footnote.** Early `SUMMARY.md` files carry a generic "2-vCPU" caution; the measured runner reported 4 vCPUs (see `env.cpu_count` in every raw JSON).

### Lessons from the first run (all experiments failed for fixable reasons)
| Defect | Lesson |
|---|---|
| Airflow's **safe-mode discovery** silently skipped DAG files that lack the words "airflow" and "dag" (2 of 8 files parsed) | Make discovery explicit and assert *N files → N DAGs* in CI |
| Airflow 3.4 `DagBag` removed `include_examples` | Wrap volatile APIs in one compatibility layer and log which loader ran |
| CI cache key contained a comma | Keep keys simple; validate on a small matrix first |
| A sort key mutated its own list | Snapshot before sorting |
| Errors swallowed → a working system looked dead (5 runs happened, 0 observed) | Never `except: pass`; read the source of truth |
| Buffered stdout hid progress for 10 minutes | Unbuffered, timestamped, heartbeat logging |
| An expected-failure test accepted *any* failure | Assert the reason and the side effects |
| Artifact upload rejected `:` in log paths | Pack logs into archives |

The second run produced valid results for all ten workflows. Details: wiki → *Threats to Validity and Lessons*.

---

## 9. Provenance and reproducibility

| Workflow | Run | Cells committed |
|---|---|--:|
| 00 · env smoke | [48412285979](https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412285979) | 8 |
| 01 · DAG quality | [48412311679](https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412311679) | 2 |
| 02 · ETL idempotency | [48412334746](https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412334746) | 8 |
| 03 · mapping vs static | [48412362404](https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412362404) | 6 |
| 04 · parse benchmark | [48412386317](https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412386317) | 12 |
| 05 · executor parallelism | [48412409520](https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412409520) | 6 |
| 06 · scheduling semantics | [48413900457](https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48413900457) | 4 |
| 07 · resilience | [48412456261](https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412456261) | 2 |
| 08 · Celery topology | [48412481527](https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412481527) | 4 |
| 09 · scheduler latency | [48412502818](https://github.com/anuxlab/Apache-Airflow-Lab/actions/runs/48412502818) | 3 |

* Environment: Ubuntu-based GitHub runner (kernel 7.0.0-azure), Python 3.11.18, Airflow 3.1.8 / 3.4.0 with the official constraints files, Postgres 16 and Redis 7 service containers.
* Deterministic inputs: synthetic data are seeded by date (`random.Random(f"{seed}-{ds}")`), so ETL row counts are exactly reproducible.
* Every committed number is traceable: `docs/results/<workflow>/raw/*.json` → `SUMMARY.md` → this README.

---

## 10. Roadmap

* Repeat each cell ≥ 5× and report medians with dispersion (bootstrap CIs).
* Measure scheduler CPU and DB load alongside E10; add a `parsing_processes` sweep.
* Profile E06 start-up overhead to confirm or refute the CPU-contention hypothesis.
* Add a KubernetesExecutor study on a local `kind` cluster and a deferrable-operator (triggerer) experiment.
* Extend E04 with serialised-DAG size and scheduler memory; add a Postgres load target to E03.
* Compare Airflow 3.x with a second orchestrator on the same workloads.

---

## 11. Knowledge map (wiki)

| Part | Topics |
|---|---|
| **I · Foundations** | orchestration fundamentals · DAG theory (critical path, parallelism bound) · Airflow 3 architecture · tasks, operators, XCom, task states · scheduling, logical dates, catch-up, assets · trigger rules, branching, dynamic mapping · executors, pools and concurrency limits · metadata database and retention · sensors and deferrable operators · connections, secrets, security · deployment models · performance and capacity theory · design patterns, testing, observability |
| **II · Experiments** | goals and hypotheses · design and setup · results for E00–E10 · threats to validity · post-mortem of the first run |
| **III · Industry practice** | reported scale at Uber, Shopify, Lyft, Adyen, Bosch, Pinterest and others · survey statistics · Airflow vs open-source and proprietary alternatives (feature tables, decision guide) |
| **IV · Reference** | 12 worked numericals with solutions · research directions · reproduction guide · glossary · references |

Every wiki chapter ends with graded questions and answers (basic → advanced), many with worked numerical solutions.

---

<sub>Apache Airflow® is a trademark of the Apache Software Foundation. This project is independent and not endorsed by the ASF. Figures in the wiki were generated from the committed result archives.</sub>

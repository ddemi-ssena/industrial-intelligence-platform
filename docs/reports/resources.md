# Resource usage

Estimates come from the approved plan (§6.1). Measured values replace them as each milestone is reached. Any measured value more than 30% above its estimate triggers a review of the budget.

## Recommended WSL2 settings (applied manually by the developer)

`%UserProfile%\.wslconfig`:

```ini
[wsl2]
memory=9GB
swap=4GB
processors=6
```

Also enable `autoMemoryReclaim=gradual`; the section it belongs in depends on your WSL version (check `wsl --version`). After editing, run `wsl --shutdown` and restart Docker Desktop.

## Measurements

| Milestone | Scenario | Services | Measured | Estimate | Notes |
|---|---|---|---|---|---|
| M0 | Idle core infrastructure | kafka, mongo, redis | **~0.63 GB** (kafka 413 MiB, mongo 208 MiB, redis 8 MiB) | ≤ 2.5 GB | 2026-12-15, `docker stats --no-stream` about 30 s after healthy. The Docker VM reported 7.68 GiB visible. Idle only: Kafka grows towards its 512 MB heap under load, and Mongo's cache fills towards its 512 MB cap (verified via `serverStatus`). |
| M2 | A: streaming dev | + producer, processor, scorer, api | **partial, feature 19: ~1.62 GiB containers + ~0.25 GiB scorer** (kafka 540 MiB, mongo 367 MiB, redis 15 MiB, plus the `ml` profile for the scorer's startup: mlflow 657 MiB, mlflow-postgres 43 MiB; scorer worker peak 249 MiB working set) | ~3.3 GB steady / ~4 GB peak | 2026-12-25, feature 19 real run: core and `ml` profiles together, processor and scorer on the host, API not running. Containers from `docker stats --no-stream` right after the run; the scorer's Python worker sampled every 250 ms over one minute that included a 1,453-reading replay. The processor was not sampled. Throughput: the scorer worked through a 99,198-message `sensor.processed` backlog in about 21 s (~4,700 msg/s, a quarter of it skipped as stale), and a 1,453-reading replay went producer → processor → scorer in under 10 s. Kafka and MongoDB stay well below their 1.2 GiB limits. |
| M3 | B: ELT dev | mongo, postgres, airflow ×3 + task | **~1.71 GiB idle / ~1.90 GiB during an extract** (idle: scheduler 748 MiB, api-server 314 MiB, dag-processor 221 MiB, postgres 109 MiB, mongo 359 MiB) | ~3.2 / ~4.5 GB | 2026-12-22, `docker stats --no-stream`, Kafka and Redis stopped. The run snapshot 73,456 readings; the scheduler (which runs the tasks under the LocalExecutor) peaked at ~944 MiB of its 1.5 GiB limit in the samples taken. One short run was sampled, so the true peak may be a little higher; the extract streams 10,000-row batches, so a full-dataset snapshot should not grow it much (to be confirmed after the M2 backfill). **2026-12-23, full `iip_elt` chain (extract + `dbt build` in the scheduler, feature 14):** a single full run on a fresh scheduler peaked at ~911 MiB, but clearing `dbt_build` in two runs back to back peaked at **~1.32 GiB** of the 1.5 GiB limit (continuous `docker stats` sampling). That left about 180 MiB of headroom, so the scheduler's `mem_limit` is now **2 GiB** (dbt's DuckDB alone may use up to its 1 GB `memory_limit`). |
| M4 | C: ML dev | postgres, mlflow (+ host training) | **~0.72 GiB idle / ~0.74 GiB during the live test** (mlflow 636 MiB idle, 651 MiB peak; mlflow-postgres 86 MiB) | ~1.3 GB WSL + ~1.5 GB host | 2026-12-25, feature 17a, `ml` profile only (MongoDB also up, Kafka, Redis and Airflow stopped); idle from `docker stats --no-stream` after healthy, peak from continuous sampling over five back-to-back runs of `ml/tests/test_mlflow_live.py`. With MLflow's defaults (4 workers plus the job runner) the server needed ~1.7 GiB and crash-looped under its first 768 MiB limit, so it runs with `--workers=2` and `MLFLOW_SERVER_ENABLE_JOB_EXECUTION=false` (docs/mlflow.md), and its `mem_limit` is **1 GiB**; mlflow-postgres has 256 MiB. **Host training, 2026-12-25 (feature 17b, `scripts/train_anomaly_models.py`):** 625 s wall time (features 434 s, Isolation Forest fit 11 s / score 20 s, LOF fit 48 s / score 105 s), peak working set **~2.49 GiB** of the Python process (sampled every second), against the ~1.5 GB host estimate: **+66 %, above the 30 % review trigger**. Training already runs alone on the host (rules 1 and 2 below); the container side was not sampled during this run. |
| M6 | D: full demo | all except training (`app` and `pipeline` profiles) | **~2.7–3.0 GiB idle** (mlflow 676 MiB, kafka 600 MiB, airflow-scheduler 496 MiB, mongo 396 MiB, dag-processor 333 MiB, airflow-api-server 250 MiB, scorer 213 MiB, api 118 MiB, both Postgres 91 MiB, processor 37 MiB, redis 15 MiB, frontend 12 MiB) | ~5.3 / ~6.6 GB | 2026-12-28, feature 26, `docker stats` sampled for 40 s while reading the API, every service `healthy`, no messages flowing and no DAG running. **Not measured: the peak of an `iip_elt` run together with a replay.** Adding the separately measured peaks (scheduler ~1.32 GiB in M3, producer 758 MiB) gives an estimate of ~4.6 GiB, within the 7 GB budget. Peak process memory in the containers: producer 758 MiB (it loads the whole Parquet file; limit 1 GiB), scorer 285 MiB (limit 512 MiB), api 140 MiB (limit 512 MiB), processor 56 MiB (limit 256 MiB) during a 1,000-reading replay. |

## Do not run at the same time
1. Model training ↔ Airflow extract/dbt tasks
2. Full max-speed backfill ↔ training ↔ dbt build
3. The M1 full-CSV notebook ↔ the Docker stack beyond core infrastructure
4. Vite dev server ↔ frontend container
5. The Airflow profile ↔ Kafka/processor/scorer during M3 work
6. Multiple processor replicas ↔ Airflow

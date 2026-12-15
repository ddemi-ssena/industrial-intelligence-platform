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
| M2 | A: streaming dev | + producer, processor, scorer, api | _pending_ | ~3.3 GB steady / ~4 GB peak | |
| M3 | B: ELT dev | mongo, postgres, airflow ×3 + task | _pending_ | ~3.2 / ~4.5 GB | |
| M4 | C: ML dev | postgres, mlflow (+ host training) | _pending_ | ~1.3 GB WSL + ~1.5 GB host | |
| M6 | D: full demo | all except training | _pending_ | ~5.3 / ~6.6 GB | must stay ≤ 7 GB |

## Do not run at the same time
1. Model training ↔ Airflow extract/dbt tasks
2. Full max-speed backfill ↔ training ↔ dbt build
3. The M1 full-CSV notebook ↔ the Docker stack beyond core infrastructure
4. Vite dev server ↔ frontend container
5. The Airflow profile ↔ Kafka/processor/scorer during M3 work
6. Multiple processor replicas ↔ Airflow

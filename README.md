# Industrial Intelligence Platform

[![CI](https://github.com/ddemi-ssena/industrial-intelligence-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/ddemi-ssena/industrial-intelligence-platform/actions/workflows/ci.yml)

Real-time data engineering, anomaly detection and predictive-maintenance support built on the [MetroPT-3 dataset](https://archive.ics.uci.edu/dataset/791/metropt+3+dataset). The dataset contains sensor readings from the air production unit of a single metro train, and the platform replays them as a live stream.

```
MetroPT-3 ─► producer ─► Kafka ─► processor ─► MongoDB (history) + Redis (live state)
                                       └─► scorer (ML) ─► anomalies
Airflow ─► Mongo → Parquet → DuckDB → dbt marts        MLflow (experiments, model registry)
FastAPI (REST + SSE) ─► React dashboard
```

> **Status: M0 (scaffold).** Tooling and infrastructure only. No application logic yet.
> See [`docs/adr/`](docs/adr/) for the architecture decisions, and [`docs/concepts/`](docs/concepts/) for plain-language explanations.

## Prerequisites

- Docker Desktop (WSL2 backend). 16 GB of RAM is enough if you use the profiles; see [`docs/reports/resources.md`](docs/reports/resources.md).
- [uv](https://docs.astral.sh/uv/) ≥ 0.9. It installs Python 3.12 for the project and does not touch your system Python.
- Node.js ≥ 20 (developed on 24).

## Quick start

```bash
# Python workspace (all services share one lockfile)
uv python install 3.12
uv sync --all-packages
uv run poe check            # lint + typecheck + tests

# Frontend
cd frontend
npm ci
npm run lint
npm test -- --run
npm run build
cd ..

# Dataset (~218 MB download, checksum-verified; writes data/raw/)
uv run python scripts/download_dataset.py
uv run python scripts/profile_dataset.py   # regenerates docs/reports/data-profile.md
uv run python scripts/explore_dataset.py   # regenerates docs/reports/eda-timeseries.md
uv run python scripts/measure_identity.py  # regenerates docs/reports/event-identity.md
uv run python scripts/baseline_detector.py # regenerates docs/reports/baseline.md (about 6 min)

# Infrastructure
cp .env.example .env        # local-only config; never committed
docker compose --profile core up -d
docker compose --profile core ps      # kafka, mongo, redis should be "healthy"
                                      # (kafka-init and mongo-init exit 0 after creating the
                                      #  topics and the MongoDB collections)
docker compose --profile core up -d mongo-init   # re-apply collections, validators, indexes

# Replay the dataset into Kafka (needs the core profile and the Parquet)
uv run iip-producer --speed max --limit 1000   # fast smoke run
uv run iip-producer --speed 60                 # one source minute per second
uv run iip-producer --help                     # --interval, --start/--end, --limit

# Validate sensor.raw, store readings in MongoDB (idempotent), update the Redis live state,
# publish sensor.processed, route rejects to sensor.dlq and log them in data_quality_logs
uv run --env-file .env iip-processor           # Ctrl+C stops after the current batch
uv run --env-file .env iip-reconcile           # duplicate check (read-only; --repair to fix)
uv run --env-file .env iip-live-state          # Redis vs MongoDB (read-only; --rebuild to fix)
# Score sensor.processed with the champion (needs the ml profile too; docs/scorer.md)
uv run --env-file .env iip-scorer              # anomalies to machine_events, sensor.anomalies, Redis
uv run --env-file .env iip-load-events         # failure intervals into machine_events

# Live API and dashboard (docs/api.md): API on http://127.0.0.1:8100, dashboard on :5173
uv run --env-file .env iip-api                 # machines, readings, anomalies, analytics, models, stream
cd frontend && npm run dev                     # /, /machines/<id>, /anomalies, /analytics; proxies /api
docker compose --profile core down

# Or run the whole live stack in containers instead of the uv and npm commands above
# (docs/concepts/docker-compose.md); the first start builds the images
docker compose --profile app up -d             # core + MLflow + processor, scorer, API, dashboard
docker compose --profile app ps                # every service "healthy"; dashboard on http://127.0.0.1:8090
docker compose run --rm producer --speed 60 --limit 1000   # replay on demand
docker compose --profile app down              # the data stays in the volumes

# ELT (docs/pipeline.md): Airflow on http://127.0.0.1:8080 (login admin, password from .env)
docker compose --profile pipeline up -d        # MongoDB + Postgres + Airflow; no Kafka/Redis
docker compose exec airflow-scheduler airflow dags trigger iip_elt   # extract + dbt + gate; after unpausing
uv run --env-file .env pytest services/pipeline  # extract live tests (throwaway iip_test_* db)
docker compose --profile pipeline down
uv run poe dbt-build                           # dbt + quality tests: raw -> iip.duckdb, marts/*.parquet

# MLflow (docs/mlflow.md): tracking server and model registry on http://127.0.0.1:5000
docker compose --profile ml up -d              # MLflow + its own Postgres; stop Airflow (Kafka/Redis only for training)
uv run --env-file .env pytest ml/tests/test_mlflow_live.py   # live round trip (throwaway iip_test_*)
uv run --env-file .env python scripts/train_anomaly_models.py  # IF + LOF, sets @champion (about 11 min)
uv run python scripts/evaluate_models.py       # model-evaluation.md from the score files (no MLflow)
docker compose --profile ml down
```

## Python tasks

| Command | What it does |
|---|---|
| `uv run poe fmt` | Auto-format and auto-fix |
| `uv run poe lint` | `ruff check` + format check |
| `uv run poe typecheck` | `mypy --strict` |
| `uv run poe test` | `pytest` across all packages |
| `uv run poe check` | All of the above |

## Tests and CI

GitHub Actions ([`ci.yml`](.github/workflows/ci.yml)) runs three jobs on every push to `main` and on every pull request:

| Job | What it runs |
|---|---|
| `python` | `uv run poe check` |
| `frontend` | lint, typecheck, tests, build |
| `integration` | builds every image, starts the stack without the scorer, then runs the live tests and the end-to-end test |

The live tests (`*_live.py`) skip without `.env`; in CI a skip fails the job. The end-to-end test (`tests/test_end_to_end.py`) sends generated readings through the producer, Kafka, the processor, MongoDB, Redis, the API and the dashboard proxy. It writes to the real topics, so it runs only with `IIP_E2E=1`, and it refuses a stack that already holds data. Locally, give it a throwaway project; stop your own stack first, because both use the same ports:

```bash
docker compose -p iip-e2e --env-file .env.example --profile app up -d --wait kafka mongo redis mlflow processor api frontend
IIP_E2E=1 uv run --env-file .env.example pytest tests/test_end_to_end.py
docker compose -p iip-e2e --env-file .env.example --profile app down -v   # deletes only this project's data
```

The scorer is not part of the end-to-end test: it needs a trained champion model.

## Repository layout

| Path | Purpose |
|---|---|
| `packages/iip_core` | Shared domain logic: schemas, validation, features. Pure Python, **no I/O**. |
| `packages/iip_dataset` | MetroPT-3 I/O: download, checksum pin, typed CSV loader, Parquet copy |
| `services/producer` | Replays the pinned dataset into Kafka |
| `services/processor` | Validates, deduplicates and persists events (MongoDB, Redis, DLQ) |
| `services/scorer` | Online anomaly scoring |
| `services/api` | FastAPI: history, live state, analytics, SSE |
| `services/pipeline` | ELT: the MongoDB extract into the raw Parquet layer (run by Airflow) and the dbt tooling |
| `ml/` | Training and evaluation with MLflow |
| `tests/` | The end-to-end test across the services |
| `dbt/` | dbt-duckdb models: staging and intermediate (docs/pipeline.md) |
| `airflow/` | Airflow DAGs (M3) |
| `frontend/` | React + TypeScript dashboard |
| `infra/compose/` | Container init scripts (topics, collections, indexes) and the Airflow, MLflow and Python service images |
| `scripts/` | One-off CLIs, e.g. `download_dataset.py` |
| `data/`, `warehouse/` | Local data, not committed. Only `data/reference/` is versioned. |
| `docs/` | ADRs, concept guides, [event schema](docs/event-schema.md), [MongoDB collections](docs/mongodb.md), [logs and counters](docs/observability.md), [reports](docs/reports/README.md) |

## Milestones

| | Milestone | Status |
|---|---|---|
| M0 | Scaffold | done |
| M1 | Dataset exploration, data quality, event identity | — |
| M2 | Streaming core (Kafka, MongoDB, Redis) + thin vertical slice | — |
| M3 | ELT: Airflow, DuckDB, dbt | — |
| M4 | Anomaly detection + MLflow | — |
| M5 | Scorer, full API, dashboard | — |
| M6 | Production readiness: CI, docs, demo | — |

## Dataset and licence

The MetroPT-3 dataset is by Davari, Veloso, Ribeiro and Gama (2021), published in the UCI Machine Learning Repository, DOI [10.24432/C5VW3R](https://doi.org/10.24432/C5VW3R), under CC BY 4.0. It covers one real compressor. Any additional machines shown in demos are explicitly marked as simulated.

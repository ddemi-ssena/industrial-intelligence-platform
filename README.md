# Industrial Intelligence Platform

[![CI](https://github.com/ddemi-ssena/industrial-intelligence-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/ddemi-ssena/industrial-intelligence-platform/actions/workflows/ci.yml)

This platform watches an industrial air compressor. It replays seven months of real sensor readings as a live stream, stores them without duplicates, flags unusual behaviour with a machine-learning model, and shows everything on a dashboard.

The data is the public [MetroPT-3 dataset](https://archive.ics.uci.edu/dataset/791/metropt+3+dataset): about 1.5 million readings from the compressor of one metro train, including four documented air leaks.

## How it works

```mermaid
flowchart TB
    data[("MetroPT-3 dataset")]
    producer["Producer"]
    processor["Processor"]
    scorer["Scorer"]
    dlq{{"Kafka: sensor.dlq"}}
    anomalies{{"Kafka: sensor.anomalies"}}
    training["Model training"]
    mlflow[("MLflow registry")]
    mongo[("MongoDB: history,<br/>source of truth")]
    redis[("Redis: live values,<br/>rebuildable")]
    elt["Airflow, dbt, DuckDB:<br/>daily tables (Parquet)"]
    api["FastAPI: REST and live stream"]
    dashboard["React dashboard"]

    data --> producer
    data --> training --> mlflow
    producer -- "Kafka: sensor.raw" --> processor
    processor -- "Kafka: sensor.processed" --> scorer
    processor -- "rejected" --> dlq
    mlflow -- "champion model" --> scorer
    scorer --> anomalies
    processor --> mongo & redis
    scorer --> mongo & redis
    mongo --> elt --> api
    mongo & redis & mlflow --> api
    api --> dashboard

    classDef stream fill:#dbeafe,stroke:#1d4ed8,color:#111827
    classDef store fill:#dcfce7,stroke:#15803d,color:#111827
    classDef learn fill:#f3e8ff,stroke:#7e22ce,color:#111827
    classDef batch fill:#ffedd5,stroke:#c2410c,color:#111827
    classDef serve fill:#f3f4f6,stroke:#374151,color:#111827
    class producer,processor,scorer,dlq,anomalies stream
    class mongo,redis store
    class training,mlflow learn
    class elt batch
    class data,api,dashboard serve
```

- **Streaming.** The producer replays the readings into Kafka. The processor checks each one, stores it in MongoDB and updates the live values in Redis. Bad readings go to a separate topic with their reasons.
- **Machine learning.** The scorer rates each reading with the best trained model and records the unusual ones.
- **Analytics.** Airflow copies the history into Parquet files; dbt turns it into tested daily tables.
- **Serving.** One API feeds the dashboard, which updates while readings arrive.

The reasons behind the design are in the [architecture decisions](docs/adr/0001-architecture-overview.md). New to these tools? Start with [the concepts](docs/concepts/README.md).

## Screenshots

Taken during and just after a replay of June 2020 readings, inside the third documented air leak. Click an image to enlarge it.

| Overview | Machine |
|---|---|
| [![Overview page: live reading and anomaly totals, machine status online, current sensor values, and three daily trend charts](docs/images/overview.png)](docs/images/overview.png) | [![Machine page: machine details, live status and sensor values, and health indicators](docs/images/machine.png)](docs/images/machine.png) |
| **Anomalies** | **Analytics** |
| [![Anomalies page: a list of flagged readings, newest first, with time, score and model](docs/images/anomalies.png)](docs/images/anomalies.png) | [![Analytics page: four daily charts and a table with one row of averages per day](docs/images/analytics.png)](docs/images/analytics.png) |

## What it demonstrates

- **No duplicates and no lost readings.** The same reading can arrive twice, and a service can crash halfway. Each reading is still stored and counted once ([how](docs/adr/0002-idempotent-timeseries-persistence.md)).
- **Speed to spare.** The processor stores about 1,000 new readings per second. The real compressor sends one every 10 seconds ([measurements](docs/reports/throughput.md)).
- **Compared detectors.** The chosen model, an Isolation Forest, flagged readings in all four failure periods. Outside them and the week before each, it flagged 0.8 % of the readings it scored. The failure periods also decided which model was chosen, so this is not an independent test ([evaluation](docs/reports/model-evaluation.md)).
- **Tested data and code.** Each analytics table has quality checks, and every push runs the full test suite against real containers ([tests and CI](#tests-and-ci)).

An anomaly means "this looks unusual", not "this will break". Read the [known limitations](docs/limitations.md) before drawing conclusions.

## Quick start

You need:

- Docker Desktop. The whole stack uses about 3 GB of memory when idle; 16 GB in the computer is enough ([measurements](docs/reports/resources.md)).
- [uv](https://docs.astral.sh/uv/) 0.9 or newer. It installs Python 3.12 for this project only.

Node.js is needed only for work on the dashboard.

**1. Get the code's dependencies and the data** (about 218 MB):

```bash
cp .env.example .env        # local settings; the values work as they are
uv sync
uv run python scripts/download_dataset.py
```

**2. Start the platform.** The first start builds the images and takes several minutes.

```bash
docker compose --profile app up -d
docker compose --profile app ps
```

Every service should become `healthy`, except the scorer: it restarts until a model exists (step 4).

**3. Replay some readings** and open the dashboard at http://127.0.0.1:8090:

```bash
docker compose run --rm producer --speed max --start "2020-06-05 09:00:00" --limit 1000
```

These readings start one hour before the third documented air leak and run into it. The Overview, Machine and Anomalies pages now work with live data.

**4. Train the model** (optional, about 11 minutes and 2.7 GB of memory). The scorer then starts by itself and works through the readings you replayed:

```bash
uv run --env-file .env python scripts/train_anomaly_models.py
```

Training also rewrites `docs/reports/anomaly-models.md` with your results.

**5. Build the analytics** (optional). This fills the Analytics page and the daily trends:

```bash
uv run --env-file .env iip-load-events          # the four documented failures
docker compose --profile pipeline up -d         # adds Airflow
docker compose exec airflow-scheduler airflow dags unpause iip_elt
```

Unpausing starts a run, and then one every day. Follow it at http://127.0.0.1:8080 (user `admin`, password `AIRFLOW_ADMIN_PASSWORD` from `.env`).

**Stop everything.** The data stays in Docker volumes:

```bash
docker compose --profile app --profile pipeline down
```

Next: the [five-minute demo](docs/demo.md).

## Other ways to run it

The services also run directly on your computer, which is easier while changing code. `docker compose --profile core up -d` starts only Kafka, MongoDB and Redis.

<details>
<summary>All commands</summary>

```bash
# Python workspace (all services share one lockfile)
uv python install 3.12
uv sync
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

</details>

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
| `dbt/` | dbt-duckdb models and data quality tests: staging, intermediate and marts ([docs/pipeline.md](docs/pipeline.md)) |
| `airflow/` | The Airflow DAG `iip_elt` |
| `frontend/` | React + TypeScript dashboard |
| `infra/compose/` | Container init scripts (topics, collections, indexes) and the Airflow, MLflow and Python service images |
| `scripts/` | Command-line tools: dataset download, reports, model training and evaluation |
| `data/`, `warehouse/` | Local data, not committed. Only `data/reference/` is versioned. |
| `docs/` | All documentation, indexed in [docs/README.md](docs/README.md) |

## Documentation

[docs/README.md](docs/README.md) lists every document. Good places to start:

| Question | Read |
|---|---|
| Why is it built this way? | [Architecture decisions](docs/adr/0001-architecture-overview.md) |
| What do these technologies do? | [Concepts](docs/concepts/README.md) |
| How good are the models? | [Model evaluation](docs/reports/model-evaluation.md) |
| What does it not do? | [Known limitations](docs/limitations.md) |
| How do I show it to someone? | [Demo](docs/demo.md) |

## Milestones

| | Milestone | Status |
|---|---|---|
| M0 | Scaffold | done |
| M1 | Dataset exploration, data quality, event identity | done |
| M2 | Streaming core: Kafka, MongoDB, Redis | done |
| M3 | ELT: Airflow, DuckDB, dbt | done |
| M4 | Anomaly detection and MLflow | done |
| M5 | Scorer, API, dashboard | done |
| M6 | Production readiness: full Docker stack, observability, CI, documentation | done |

## Licence and dataset

The code and documentation are under the [MIT licence](LICENSE). The MetroPT-3 data, including the small extract in `data/reference/`, is not: it keeps its own licence, CC BY 4.0.

The MetroPT-3 dataset is by Davari, Veloso, Ribeiro and Gama (2021), published in the UCI Machine Learning Repository, DOI [10.24432/C5VW3R](https://doi.org/10.24432/C5VW3R), under CC BY 4.0. It covers one real compressor. Any additional machines shown in demos are explicitly marked as simulated.

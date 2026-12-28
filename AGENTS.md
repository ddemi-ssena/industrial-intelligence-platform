# AGENTS.md

Instructions for AI coding agents working in this project. Codex and other
compatible tools read this file directly; Claude Code reads `CLAUDE.md`, which
imports it.

AI tools must not add AI attribution to commits or pull requests, including AI
`Co-Authored-By` trailers or generated-by signatures. Preserve genuine human
attribution.

## What this is

**Industrial Intelligence Platform**: real-time data engineering, anomaly
detection and predictive-maintenance support built on the MetroPT-3 dataset
(sensor readings from one metro train's air compressor), replayed as a live
stream.

- Streaming: producer -> Kafka -> processor -> MongoDB (time series, source of
  truth) + Redis (derived, rebuildable live state) + DLQ.
- Analytics: Airflow + dbt + DuckDB over Parquet.
- ML: scikit-learn anomaly detectors tracked in MLflow; an online scorer.
- Serving: FastAPI (history, live state, analytics, SSE) and a React +
  TypeScript dashboard.

Architecture decisions live in `docs/adr/`. Read the relevant ADR before
changing persistence, identity, or Redis behavior.

## Proportional engineering

Build for established requirements, not hypothetical scale, threats, or future
flexibility. Reuse existing code, the standard library, native platform features,
and installed dependencies before adding machinery.

- Unknown scale or extensibility defaults to the smaller reversible design. Do
  not infer enterprise, multi-tenant, hostile-user, or compliance requirements.
- Derive trust and data-integrity boundaries from actual reachability: untrusted
  input, auth/session/ownership, shared persisted data, destructive operations,
  payments, secrets, and sensitive data.
- Ask only when an unknown materially changes behavior, architecture, persisted
  data, interoperability, a real security boundary, or cost. Otherwise choose the
  simplest repository-native implementation.
- Add an abstraction, dependency, service, configuration surface, compatibility
  layer, or security mechanism only for a current requirement.
- Simplicity never removes real trust-boundary validation, data-loss prevention,
  accessibility, explicit security requirements, configured tests, or project rules.

## Conventions

- Python 3.12, one `uv` workspace (`packages/*`, `services/*`, `ml`), one
  `uv.lock`. Add dependencies to the member that uses them, not the root.
- `packages/iip_core` is pure domain logic with **no I/O**; services own I/O.
  Dataset file I/O lives in `packages/iip_dataset`.
- `ruff` (line length 100) and `mypy --strict` must pass.
- Frontend: React 19 + TypeScript + Vite in `frontend/`, managed with `npm`.
- Never commit `.env`, data under `data/` (except `data/reference/`), or
  `warehouse/` contents.

## Commands

Run Python commands from the repo root and frontend commands from `frontend/`.

**Setup**

- Python deps: `uv sync`
- Frontend deps: `npm install` (in `frontend/`)
- Env file: copy `.env.example` to `.env`
- Dataset: `uv run python scripts/download_dataset.py` (downloads, verifies
  the pinned SHA-256, writes `data/raw/metropt3.csv` and `.parquet`)
- Dataset profile: `uv run python scripts/profile_dataset.py` (regenerates
  `docs/reports/data-profile.md` and its figures; needs the Parquet)
- Time-series EDA: `uv run python scripts/explore_dataset.py` (regenerates
  `docs/reports/eda-timeseries.md` and its figures; needs the Parquet)
- Event identity evidence: `uv run python scripts/measure_identity.py`
  (regenerates `docs/reports/event-identity.md`; needs the Parquet)
- Statistical baseline detector: `uv run python scripts/baseline_detector.py` (regenerates
  `docs/reports/baseline.md` and writes `data/processed/baseline_scores.parquet`; needs the
  Parquet; about 6 minutes and 2.3 GB of memory; not alongside dbt or Airflow)

**Python**

- Format and auto-fix: `uv run poe fmt`
- Lint (ruff + format check): `uv run poe lint`
- Typecheck: `uv run poe typecheck`
- Test: `uv run poe test`
- All Python checks: `uv run poe check`
- End-to-end test: `IIP_E2E=1 uv run --env-file .env.example pytest tests/test_end_to_end.py`
  (producer to dashboard proxy, without the scorer; only on a throwaway compose project, never on
  a stack with data, which it refuses; start and removal commands in `README.md`, "Tests and CI")
- CI: `.github/workflows/ci.yml` runs `poe check`, the frontend checks, every image build, the live
  tests and the end-to-end test on pushes to `main` and on pull requests; a skipped live test fails

**Frontend**

- Dev server: `npm run dev` (http://localhost:5173)
- Build: `npm run build`
- Preview: `npm run preview`
- Lint: `npm run lint`
- Typecheck: `npm run typecheck`
- Test: `npx vitest run` (`npm test` starts watch mode in a terminal)

**Infrastructure**

- Run the whole live stack in containers: `docker compose --profile app up -d` (core and `ml`
  services plus the processor, scorer, API on http://127.0.0.1:8100 and dashboard on
  http://127.0.0.1:8090; `--build` after a code change; stop the host-run API first; the scorer
  restarts until a champion is trained; see `docs/concepts/docker-compose.md`)
- Replay through the producer container: `docker compose run --rm producer --speed 60 --limit 1000`
  (profile `replay`, never started by `up`; same options as `iip-producer`)
- Logs: `IIP_LOG_FORMAT=json` gives one JSON object per line with `event` and counter fields (the
  containers set it; host runs default to text; see `docs/observability.md`)
- Start core services (Kafka, MongoDB, Redis): `docker compose --profile core up -d`
  (the one-shot `kafka-init` service creates the Kafka topics, and `mongo-init` creates the
  MongoDB collections, validators and indexes; re-run it with
  `docker compose --profile core up -d mongo-init`)
- Delete spike evidence: `uv run --env-file .env python scripts/spike_timeseries_delete.py`
  (regenerates `docs/reports/timeseries-delete-spike.md`; needs the core profile)
- Replay the dataset into Kafka: `uv run iip-producer --speed max --limit 1000`
  (`--speed N|max`, `--interval S`, `--start/--end`, `--limit`; see `--help`;
  needs the core profile and the Parquet)
- Run the processor: `uv run --env-file .env iip-processor` (consumes `sensor.raw`
  and `sensor.dlq`; writes MongoDB `sensor_readings` and `ingest_ledger`, the Redis live state
  (`docs/redis.md`), then `sensor.processed`, `sensor.dlq` and `data_quality_logs`; needs the
  core profile and `.env`)
- MongoDB and Redis live adapter tests: `uv run --env-file .env pytest services/processor`
  (throwaway `iip_test_*` databases and Redis database 15; skipped without `.env`)
- Reconcile `sensor_readings`: `uv run --env-file .env iip-reconcile` (read-only report of
  duplicate copies and DONE entries without a copy; `--repair` deletes non-canonical copies of
  identical groups; exit 3 means a human must look; see `docs/mongodb.md`)
- Load the documented failure intervals: `uv run --env-file .env iip-load-events` (upserts them
  into MongoDB `machine_events`; never deletes; exit 3 means records no longer in the file; see
  `docs/mongodb.md`)
- Run the online scorer: `uv run --env-file .env iip-scorer` (scores `sensor.processed` with
  `iip_anomaly_detector@champion`, resolved once at startup; writes each anomaly to MongoDB
  `machine_events`, `sensor.anomalies` and the Redis anomaly counters, and publishes it on
  `live:events`; needs the core and `ml` profiles up together and `.env`; about 250 MB on the
  host; see `docs/scorer.md`)
- Scorer live tests: `uv run --env-file .env pytest services/scorer` (MongoDB store, Redis
  counters and their publish on a private channel; throwaway `iip_test_*` database and Redis
  database 15; skipped without `.env`)
- Check the Redis live state: `uv run --env-file .env iip-live-state` (read-only comparison with
  MongoDB, anomaly counters included; exit 3 means drift; `--rebuild` recomputes it from MongoDB
  and needs the processor and the scorer stopped; see `docs/redis.md`)
- Run the API: `uv run --env-file .env iip-api` (read-only; serves `/api/health`, `/api/machines`,
  `/api/machines/{machine_id}` with `/readings` (MongoDB history, paginated) and `/status` (Redis
  live state), `/api/anomalies` (paginated), `/api/analytics/trends`, `/api/analytics/sensor-stats`
  and `/api/dashboard/summary` (the mart Parquet exports in `IIP_MARTS_DIR`, default `warehouse/marts`, plus Redis for the
  summary), `/api/models/performance` (the MLflow registry through `MLFLOW_TRACKING_URI`), and
  the `/api/stream` SSE relay of reading and anomaly events on
  http://127.0.0.1:8100; `--port` changes the port; the frontend dev server proxies `/api` to it;
  see `docs/api.md`)
- API live tests: `uv run --env-file .env pytest services/api` (Redis database 15, a private
  pub/sub channel, readings and anomalies paged from a throwaway `iip_test_*` database, and a
  throwaway `iip_test_*` registered model in MLflow when the `ml` profile is up; skipped without
  `.env`)
- Start the ELT profile: `docker compose --profile pipeline up -d` (MongoDB, Postgres and Airflow
  3.4.1 on http://127.0.0.1:8080, login `admin` with `AIRFLOW_ADMIN_PASSWORD`; no Kafka or Redis,
  so stop them first with `docker compose stop kafka redis`; every compose command needs the
  `AIRFLOW_*` variables in `.env`; see `docs/pipeline.md`)
- Run the ELT chain: `docker compose exec airflow-scheduler airflow dags trigger iip_elt` (after
  `airflow dags unpause iip_elt`; full snapshot of `sensor_readings` and `machine_events` into
  `warehouse/raw/*.parquet` plus `_manifest.json`, then `dbt build` into `warehouse/iip.duckdb`
  and `warehouse/marts/*.parquet`, then the quality gate; only reads MongoDB; rerun from dbt with
  `airflow tasks clear iip_elt -t '^dbt_build$' -d -y`; see `docs/pipeline.md`)
- Extract live tests: `uv run --env-file .env pytest services/pipeline` (throwaway `iip_test_*`
  database; skipped without `.env`)
- Build the dbt models: `uv run poe dbt-build` (from the repo root; `dbt build --project-dir dbt
  --profiles-dir dbt`; reads `warehouse/raw/*.parquet`, writes `warehouse/iip.duckdb` and the
  mart exports `warehouse/marts/*.parquet`, and runs the data quality tests (non-zero exit on a
  failure); override with `IIP_RAW_DIR` / `IIP_DUCKDB_PATH` / `IIP_MARTS_DIR`; models in
  `dbt/models/`; see `docs/pipeline.md`)
- Start the ML profile: `docker compose --profile ml up -d` (MLflow 3.19.0 tracking server and
  model registry on http://127.0.0.1:5000 (use `127.0.0.1`, not `localhost`), with its own Postgres
  and served artifacts; stop Airflow first, and Kafka and Redis too unless the scorer runs;
  every compose command needs `MLFLOW_DB_PASSWORD` in `.env`; host tools reach it through
  `MLFLOW_TRACKING_URI`; see `docs/mlflow.md`)
- Train the anomaly models: `uv run --env-file .env python scripts/train_anomaly_models.py`
  (Isolation Forest and LOF on steady readings, both registered in `iip_anomaly_detector`,
  `@champion` moved to the selected one; regenerates `docs/reports/anomaly-models.md` and
  writes `data/processed/anomaly_scores.parquet`; needs the Parquet and the `ml` profile; about
  11 minutes and 2.7 GB of memory on the host; not alongside dbt or Airflow; see
  `docs/mlflow.md`)
- Evaluate the models: `uv run python scripts/evaluate_models.py` (regenerates
  `docs/reports/model-evaluation.md` and its figures from `data/processed/baseline_scores.parquet`,
  `data/processed/anomaly_scores.parquet` and the raw Parquet; needs no MLflow; about 25 seconds
  and 1.6 GB of memory)
- MLflow live tests: `uv run --env-file .env pytest ml/tests/test_mlflow_live.py` (a smoke run
  and a tiny anomaly-model training under throwaway `iip_test_*` names, each loaded back by alias,
  then deleted; skipped without `MLFLOW_TRACKING_URI`)
- Stop: `docker compose --profile core down` (and `docker compose --profile pipeline down`,
  `docker compose --profile ml down`, `docker compose --profile app down`)
- Validate compose file: `docker compose config -q`

There is no single combined Verify command yet; run `uv run poe check` and the
frontend lint, typecheck, test, and build commands. No browser test harness is
configured.

## Testing

Tests are configured and are a gate: logic-bearing changes ship with passing
tests in the same diff.

- Python: pytest, in each member's `tests/` directory.
- Frontend: Vitest + Testing Library (jsdom), test files next to source
  (`App.test.tsx`).

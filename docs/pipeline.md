# ELT pipeline: Airflow and the raw layer

The `pipeline` compose profile runs Airflow 3.4.1 (LocalExecutor) with a Postgres 18 metadata
database next to MongoDB. Its one DAG so far, `iip_extract_raw`, copies the MongoDB source of
truth into the raw Parquet layer under `warehouse/raw/`. dbt (feature 12) builds on that layer.
The full chain, retries and the quality gate arrive with feature 14.

## Running it

1. Add the Airflow variables from `.env.example` to `.env`: `AIRFLOW_DB_PASSWORD`,
   `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_SECRET_KEY` and `AIRFLOW_PORT`. Use letters, digits, `-`
   and `_` only, because the database password goes into a connection URL.
   - Compose checks the whole file, so **every** `docker compose` command, `--profile core`
     included, stops with "set ... in .env" until they are set.
   - Postgres takes `AIRFLOW_DB_PASSWORD` the first time it starts. Changing it later needs the
     `airflow-postgres-data` volume recreated, which discards Airflow's run history but no
     data.
2. Stop the streaming side first. The resource budget (docs/reports/resources.md) keeps Airflow
   and Kafka or the processor apart:

   ```bash
   docker compose stop kafka redis
   ```

3. Start the profile. It brings up MongoDB, `mongo-init`, Postgres, `airflow-init` (a one-shot
   `db migrate`), `airflow-api-server`, `airflow-scheduler` and `airflow-dag-processor`. It
   starts no Kafka or Redis.

   ```bash
   docker compose --profile pipeline up -d
   docker compose --profile pipeline ps       # every long-running service "healthy"
   ```

   The first run builds the `iip-airflow:3.4.1` image from `infra/compose/airflow/`.
4. Open http://127.0.0.1:8080 and log in as `admin` with `AIRFLOW_ADMIN_PASSWORD`.
5. `iip_extract_raw` starts paused. Unpause it and trigger it in the UI, or from the CLI:

   ```bash
   docker compose exec airflow-scheduler airflow dags unpause iip_extract_raw
   docker compose exec airflow-scheduler airflow dags trigger iip_extract_raw
   docker compose exec airflow-scheduler airflow dags list-runs iip_extract_raw
   ```

   Unpausing also creates the latest `@daily` run (`catchup=False` keeps it to one), so expect
   two runs. `max_active_runs=1` runs them one after the other. Pause it again when it should
   not run every day.
6. Stop it with `docker compose --profile pipeline down`. The named volumes keep the metadata
   and the logs.

## Image, login and secrets

- **Image.** `infra/compose/airflow/Dockerfile` extends `apache/airflow:3.4.1-python3.12`. The
  base image already ships pyarrow 25.0.1, so only `pymongo==4.20.2` is added, pinned by
  Airflow's constraints file.
- **Code.** The containers mount the extract code (`services/pipeline/src`) and `iip_core`
  read-only on `PYTHONPATH`. `./warehouse` is mounted read-write at `/opt/iip/warehouse`.
- **Login.** The simple auth manager has one user, `admin`. The image's entrypoint
  (`iip-entrypoint.sh`) writes its passwords file (mode 600) from `AIRFLOW_ADMIN_PASSWORD`
  inside the container, so the password never appears on a command line or in a log.
  Requests to the API without a token get 401.
- **Secret key.** `AIRFLOW_SECRET_KEY` signs the API server's session tokens
  (`api.secret_key`, `api_auth.jwt_secret`).
- **MongoDB access.** The extract reads MongoDB with the `MONGO_ROOT_*` credentials from `.env`,
  at host `mongo`. It never writes to MongoDB.

## The DAG `iip_extract_raw`

`airflow/dags/extract_raw.py` only wires tasks together; the logic is in `iip_pipeline`
(`services/pipeline`, tested on the host).

| task | does |
|---|---|
| `extract_sensor_readings` | snapshots `sensor_readings` into `sensor_readings.parquet` |
| `extract_machine_events` | snapshots `machine_events` into `machine_events.parquet` |
| `write_manifest` | runs only when both succeeded; writes `_manifest.json` with both row counts |

- Schedule: `@daily`, `catchup=False`, paused at creation, `max_active_runs=1`, `retries=0`.
- The documents are streamed in batches of 10,000 rows, so memory stays bounded.

## The raw layer (`warehouse/raw/`, not committed)

Each run is a **full snapshot**. It reads every document and replaces the files, so a rerun
gives the same rows when the collections have not changed. The raw layer is a faithful copy,
not a cleaned one:

- **`sensor_readings.parquet`** has one row per *physical* document, duplicates included.
  dbt staging collapses copies on `event_id` with the canonical-copy rule (lowest `token`, then
  `_id`; [ADR-0002](adr/0002-idempotent-timeseries-persistence.md)).

  | column | type |
  |---|---|
  | `_id` | string (ObjectId hex) |
  | `event_id`, `machine_id` (from `meta`), `source` (from `meta`), `processing_version` | string |
  | `timestamp` | timestamp[ms, UTC] |
  | `token` | int64 |
  | `TP2`, `TP3`, `H1`, `DV_pressure`, `Reservoirs`, `Oil_temperature`, `Motor_current` | float64 |
  | `COMP`, `DV_eletric`, `Towers`, `MPG`, `LPS`, `Pressure_switch`, `Oil_level`, `Caudal_impulses` | int8 (0 or 1) |

  No row order is promised.
- **`machine_events.parquet`** has one row per document.
  - Required: `_id`, `machine_id`, `event_type` and `timestamp`.
  - Nullable, filled for failures: `start`, `end`, `failure_type` and `severity`, plus the
    flattened `source` fields: `source_file`, `source_row`, `source_nr`, `source_failure`,
    `source_severity` and `source_report`.
  - Feature 19 extends this schema for anomaly events.
- **`_manifest.json`** is written last:

  ```json
  {"extracted_at": "2026-12-22T17:07:41.516952Z", "database": "iip",
   "tables": {"sensor_readings": 73456, "machine_events": 4}}
  ```

## Failure behaviour

- **Strict shape.** The extract checks every document against the documented shape
  ([docs/mongodb.md](mongodb.md)): exact field set, types, finite analogs and digital values of
  exactly 0 or 1. A document that breaks it fails the task with a `RawShapeError` naming its
  `_id` and the field. Nothing is coerced or skipped.
- **Atomic replacement.** Each file is written under a temporary name of its own,
  `<file>.<random>.tmp`, and moved over the old file with `os.replace` only after the writer
  closed cleanly.
  - A shape, MongoDB or disk error leaves the previous file byte-identical and removes the
    temporary file.
  - Two overlapping writers never share a temporary file.
  - Only a killed task, for example a container stopped past its 30 s grace period, can leave a
    `*.tmp` file behind. The real files are unaffected, and the leftover is safe to delete.
- **No manifest after a failure.** When either extract fails, `write_manifest` does not run, so
  the manifest still names the last complete run.
- **Not replaced together.** Each file is replaced atomically on its own, but the pair is not.
  Consumers read the manifest to know which run produced them.
- **Live collection.** The extract reads a live collection. A processor running at the same time
  can add documents during a run, which the budget already rules out, and the next run catches
  up.

## Tests

- **Unit** (`uv run poe check`): conversions, shape errors, atomic replacement, the manifest
  and settings. They use a fake cursor and `tmp_path`.
- **Live** (`uv run --env-file .env pytest services/pipeline`): run against a throwaway
  `iip_test_<hex>` database, created with the same `sensor_readings` time series options as
  `mongo-init` and dropped afterwards. They need MongoDB from either profile, and are skipped
  without `.env`.
- **The DAG file** is linted by ruff but not typechecked, because Airflow is not installed on
  the host. Check that it imports with
  `docker compose exec airflow-scheduler airflow dags list-import-errors`.

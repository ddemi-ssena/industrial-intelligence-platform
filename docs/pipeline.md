# ELT pipeline: Airflow, the raw layer and the dbt models

The `pipeline` compose profile runs Airflow 3.4.1 (LocalExecutor) with a Postgres 18 metadata
database next to MongoDB. Its one DAG so far, `iip_extract_raw`, copies the MongoDB source of
truth into the raw Parquet layer under `warehouse/raw/`. A dbt-duckdb project in `dbt/` builds
staging and intermediate models from that layer into `warehouse/iip.duckdb`
([dbt models](#dbt-models)). It runs on the host for now. The marts, the data tests and the
Parquet exports arrive with feature 13; the full chain, retries and the quality gate with
feature 14.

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

## dbt models

dbt Core 1.12 with dbt-duckdb 1.12 (DuckDB 2.0), installed with the workspace (`uv sync`, as
dependencies of `services/pipeline`). dbt is the only writer of `warehouse/iip.duckdb`
(ADR-0001).

### Running it

Run it from the repository root, after an extract (`warehouse/raw/*.parquet` must exist):

```bash
uv run poe dbt-build     # = uv run dbt build --project-dir dbt --profiles-dir dbt
```

- **Paths:**
  - Input: `warehouse/raw/`. Override it with `IIP_RAW_DIR`, or per run with
    `--vars '{raw_dir: <dir>}'`.
  - Output: `warehouse/iip.duckdb`. Override it with `IIP_DUCKDB_PATH`.
  - Mart exports: `warehouse/marts/<model>.parquet`. Override the folder with `IIP_MARTS_DIR`.
    The folder must exist: DuckDB does not create it. The default folder is kept in git through
    `warehouse/marts/.gitkeep`; create an override folder yourself.
  - Both defaults are relative to the repository root.
- **Missing raw files** fail the build with DuckDB's "No files found" error. Run
  `iip_extract_raw` first, as described above.
- **Empty raw files** build empty models.
- **`dbt/profiles.yml`** is committed. It holds no secret, only the DuckDB path, 2 threads,
  `TimeZone: UTC` and `memory_limit: 1GB`.
- **Telemetry:** `dbt_project.yml` turns dbt's anonymous usage telemetry off
  (`send_anonymous_usage_stats: false`). The `dbt/.user.yml` id file dbt still writes is
  gitignored.
- **Memory:** do not run a build together with model training (docs/reports/resources.md).

### Models

Column names are lowercase snake_case. Sensors keep the dataset's spelling, lowercased: `tp2`,
`tp3`, `h1`, `dv_pressure`, `reservoirs`, `oil_temperature`, `motor_current`, `comp`,
`dv_eletric`, `towers`, `mpg`, `lps`, `pressure_switch`, `oil_level` and `caudal_impulses`.
Every column is described in `dbt/models/*/schema.yml`.

| model | materialised | grain | notes |
|---|---|---|---|
| `stg_sensor_readings` | view | one row per logical reading | the canonical copy of each `event_id` |
| `stg_machine_events` | view | one row per `machine_events` document | renamed and typed |
| `int_sensor_measurements` | table | one row per reading and sensor | 15 rows per reading |
| `int_machine_daily_metrics` | table | one row per machine, UTC day and sensor | daily statistics |
| `dim_date` | external | one row per UTC day | first to last reading day, no gaps |
| `dim_machine` | external | one row per machine | machines seen in the readings |
| `fct_sensor_readings` | external | one row per logical reading | the canonical copy, with its UTC day |
| `fct_machine_health` | external | one row per machine and UTC day with readings | daily operating facts |

- **`stg_sensor_readings`** keeps the canonical copy per `event_id`
  ([ADR-0002](adr/0002-idempotent-timeseries-persistence.md)).
  - The canonical copy has the lowest `token`, then the lowest `_id`. ObjectId hex has a fixed
    length, so text order is ObjectId order.
  - `copy_id` is the kept copy's `_id`. `copy_count` is the number of physical copies seen,
    normally 1; feature 13's tests use it.
  - Columns: `event_id`, `machine_id`, `source`, `reading_at` (timestamptz, UTC), `token`
    (bigint), `processing_version`, `copy_id`, `copy_count`, the 7 analog sensors (double) and
    the 8 digital sensors (tinyint, 0 or 1).
- **`stg_machine_events`**
  - Columns: `machine_event_id` (the `_id`), `machine_id`, `event_type`, `event_at`, `start_at`
    and `end_at` (timestamptz, nullable), `failure_type`, `severity`, and `source_file`,
    `source_row`, `source_nr`, `source_failure`, `source_severity` and `source_report`.
- **`int_sensor_measurements`** has `event_id`, `machine_id`, `reading_at`, `reading_date`,
  `sensor`, `sensor_kind` (`analog` or `digital`) and `value`.
  - `value` is a double; digital values are 0.0 or 1.0.
  - `reading_date` is the **UTC** calendar day of `reading_at`, computed with an explicit
    `AT TIME ZONE 'UTC'`. A reading at 23:59:50Z and one at 00:00:00Z the next day fall on
    different days, whatever the session time zone.
- **`int_machine_daily_metrics`**
  - Statistics per sensor and day: `reading_count`, `min_value`, `max_value`, `avg_value` and
    `stddev_value`. The standard deviation is `stddev_samp`, null when the day has a single
    reading.
  - `on_ratio` is the share of readings at 1 for digital sensors (equal to `avg_value`). It is
    null for analog sensors.
  - Per machine and day, repeated on each sensor row: `day_reading_count`, `first_reading_at`
    and `last_reading_at`.

### Marts

The marts use dbt-duckdb's `external` materialization: each is written to
`<IIP_MARTS_DIR or warehouse/marts>/<model>.parquet` (`external_root` in `dbt/profiles.yml`), and
its DuckDB relation is a view over that file. These files are the exports the API will read
(ADR-0001: DuckDB has one writer). A rebuild overwrites them in place; how a concurrent reader
sees a replacement is left to the API features (20-21). Empty marts are written as empty files
that keep their schema.

- **`dim_date`**: `date_day`, `year`, `month`, `day`, `iso_day_of_week` (1 = Monday .. 7) and
  `is_weekend`. It spans the first to the last reading day, so days without readings are
  included.
- **`dim_machine`**: `machine_id`, `first_reading_at`, `last_reading_at`, `reading_count`
  (canonical readings) and `failure_event_count` (failure records in `machine_events`, 0 when
  none).
- **`fct_sensor_readings`**: `event_id`, `machine_id`, `reading_at`, `reading_date` (UTC),
  `processing_version` and the 15 sensors. `copy_id`, `copy_count` and `token` stay in staging.
- **`fct_machine_health`**: per machine and UTC day with readings: `day_reading_count`,
  `first_reading_at`, `last_reading_at`, `max_gap_seconds` (largest gap between consecutive
  readings within the day, null with one reading), `failure_overlap_count` and
  `in_failure_window`, `avg_oil_temperature`, `avg_motor_current`, `avg_reservoirs` and
  `comp_on_ratio`.
  - A failure interval overlaps a day when it starts before the next UTC midnight and ends at or
    after this one. Intervals without both ends are not counted.
  - **There are no health levels** (healthy, warning, failing). They are still undefined; the
    dashboard features (22-23) decide them.
- **`fct_anomaly_events`** is not built yet: no anomaly data exists until the scorer (feature
  19), and the extract does not read anomalies. A later feature adds it.

### Data quality tests

`dbt build` runs the tests in DAG order after each model. They live in the `schema.yml` files,
`dbt/tests/generic/` (`in_range`, `unique_combination`) and `dbt/tests/*.sql`. No dbt packages
are used, so the build needs no `dbt deps` and no network.

- **Null and unique:** keys and required columns are `not_null`; single-column grains are
  `unique`. Composite grains (measurement, daily metric, machine health) use
  `unique_combination`.
- **Range:** the analog sensors are `in_range` of the `analog_bounds` var in `dbt_project.yml`,
  inclusive, equal to `iip_core.processing.ANALOG_BOUNDS` (a pytest keeps them equal). Digital
  sensors accept 0 and 1. Ratios are within 0..1, counts at least 1, and gaps and overlap counts
  at least 0.
- **Count** (singular tests that return the mismatch):
  - `fct_sensor_readings` rows equal the distinct `event_id`s in the raw file;
  - `int_sensor_measurements` rows equal the readings × 15;
  - `int_machine_daily_metrics` rows equal the machine-days × 15;
  - `fct_machine_health` rows equal the machine-days;
  - `dim_date` has no missing day.
- **Referential:** the facts' `machine_id` exists in `dim_machine` and their `reading_date` in
  `dim_date`.
- **Duplicate copies:** `warn_duplicate_reading_copies` warns when a reading has more than one
  physical copy in MongoDB (`copy_count > 1`). It does not fail the build: staging keeps the
  canonical copy, so the marts stay correct. Run `iip-reconcile` to inspect and repair the
  source (docs/mongodb.md).

**A failing test** (error severity) makes `dbt build` exit non-zero and prints the test's name,
for example one starting with `in_range_stg_sensor_readings_tp2`. dbt skips every model downstream of
the failed node, so the earlier exports stay in place until a build passes. Nothing is written
to MongoDB or Redis. The ELT orchestration (feature 14) uses this exit code as its quality
gate.

### Snapshot counts

The 2026-12-22 snapshot gives these counts (`Done. PASS=86 WARN=0 ERROR=0`):

| model | rows |
|---|---|
| `stg_sensor_readings` | 73,456 |
| `stg_machine_events` | 4 |
| `int_sensor_measurements` | 1,101,840 |
| `int_machine_daily_metrics` | 270 (18 UTC days × 15 sensors) |
| `dim_date` | 125 (2020-02-01 to 2020-06-04) |
| `dim_machine` | 1 |
| `fct_sensor_readings` | 73,456 |
| `fct_machine_health` | 18 (no reading day overlaps a documented failure) |

The build takes a few seconds.

The staging views read the raw files, and the mart views read the exports, through relative
paths (`warehouse/raw/...`, `warehouse/marts/...`). Query them with the repository root as the
working directory. The intermediate tables are stored in the DuckDB file and have no such
dependency.

## Tests

- **Unit** (`uv run poe check`): conversions, shape errors, atomic replacement, the manifest
  and settings. They use a fake cursor and `tmp_path`.
- **Live** (`uv run --env-file .env pytest services/pipeline`): run against a throwaway
  `iip_test_<hex>` database, created with the same `sensor_readings` time series options as
  `mongo-init` and dropped afterwards. They need MongoDB from either profile, and are skipped
  without `.env`.
- **dbt models** (`services/pipeline/tests/test_dbt_models.py`, part of `uv run poe check`):
  - The tests write small fixture raw files with the extract's own writer into `tmp_path`.
  - They run `dbt build` in a child process (dbt-duckdb keeps its connection open in the process
    that ran it) and read the models back with `duckdb`.
  - They cover duplicate collapse (token before `_id`), types, the UTC day boundary, the daily
    statistics against values computed by hand, the marts and their Parquet exports, empty
    inputs, and that the sensor lists and analog bounds in `dbt_project.yml` equal `iip_core`.
  - They check the duplicate-copy warning and that an out-of-range reading fails the build.
  - They need no Docker and never touch `warehouse/`.
- **The DAG file** is linted by ruff but not typechecked, because Airflow is not installed on
  the host. Check that it imports with
  `docker compose exec airflow-scheduler airflow dags list-import-errors`.

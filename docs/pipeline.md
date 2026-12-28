# ELT pipeline: Airflow, the raw layer and the dbt models

The `pipeline` compose profile runs Airflow 3.4.1 (LocalExecutor) with a Postgres 18 metadata
database next to MongoDB. Its one DAG, `iip_elt`, runs the whole ELT chain: it copies the
MongoDB source of truth into the raw Parquet layer under `warehouse/raw/`, then runs the dbt-duckdb
project in `dbt/` ([dbt models](#dbt-models)), which builds `warehouse/iip.duckdb`, tests every
layer and exports the marts to `warehouse/marts/`. A quality gate task decides whether the run
passed. The same dbt project also runs on the host (`uv run poe dbt-build`).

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

   The first run builds the `iip-airflow:3.4.1` image from `infra/compose/airflow/`. If
   compose's builder asks for extra privileges, build it directly with
   `docker build -t iip-airflow:3.4.1 infra/compose/airflow`.
4. Open http://127.0.0.1:8080 and log in as `admin` with `AIRFLOW_ADMIN_PASSWORD`.
5. `iip_elt` starts paused. Unpause it and trigger it in the UI, or from the CLI:

   ```bash
   docker compose exec airflow-scheduler airflow dags unpause iip_elt
   docker compose exec airflow-scheduler airflow dags trigger iip_elt
   docker compose exec airflow-scheduler airflow dags list-runs iip_elt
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
- **dbt.** The image has its own virtualenv at `/opt/dbt-venv` with `dbt-core==1.12.8`,
  `dbt-duckdb==1.12.0` and `duckdb==2.0.1`, the versions in `uv.lock` (a pytest keeps them
  equal). A separate venv keeps dbt's pins away from Airflow's. Usage telemetry is off
  (`DBT_SEND_ANONYMOUS_USAGE_STATS=false`).
- **Code.** The containers mount the extract code (`services/pipeline/src`) and `iip_core`
  read-only on `PYTHONPATH`, and the dbt project read-only at `/opt/iip/dbt`. dbt writes its
  `target/` and `logs/` into a temporary folder, never into the mount. `./warehouse` is
  mounted read-write at `/opt/iip/warehouse`, and `IIP_RAW_DIR`, `IIP_DUCKDB_PATH` and
  `IIP_MARTS_DIR` point into it.
- **Login.** The simple auth manager has one user, `admin`. The image's entrypoint
  (`iip-entrypoint.sh`) writes its passwords file (mode 600) from `AIRFLOW_ADMIN_PASSWORD`
  inside the container, so the password never appears on a command line or in a log.
  Requests to the API without a token get 401.
- **Secret key.** `AIRFLOW_SECRET_KEY` signs the API server's session tokens
  (`api.secret_key`, `api_auth.jwt_secret`).
- **MongoDB access.** The extract reads MongoDB with the `MONGO_ROOT_*` credentials from `.env`,
  at host `mongo`. It never writes to MongoDB.

## The DAG `iip_elt`

`airflow/dags/elt.py` only wires tasks together; the logic is in `iip_pipeline`
(`services/pipeline`, tested on the host: `extract.py` and `elt.py`).

```text
extract_sensor_readings --+
                          +--> write_manifest --> dbt_build --> quality_gate
extract_machine_events ---+
```

| task | does | retries | timeout |
|---|---|---|---|
| `extract_sensor_readings` | snapshots `sensor_readings` into `sensor_readings.parquet` | 2 | 30 min |
| `extract_machine_events` | snapshots `machine_events` into `machine_events.parquet` | 2 | 30 min |
| `write_manifest` | runs only when both succeeded; writes `_manifest.json` with both row counts | 2 | none |
| `dbt_build` | runs `dbt build` (models, tests, mart exports) and returns a summary | 2 | 20 min |
| `quality_gate` | passes or fails the run from that summary and the extracted reading count | 0 | none |

- Schedule: `@daily`, `catchup=False`, paused at creation, `max_active_runs=1`. Retries wait
  1 minute.
- The documents are streamed in batches of 10,000 rows, so memory stays bounded.
- `iip_elt` replaced the earlier extract-only DAG `iip_extract_raw` (feature 11). Airflow keeps
  that DAG's old runs in its metadata and lists it until it notices the file is gone.

### Retries and the quality gate

Retries are for problems that may go away: MongoDB not reachable, dbt crashing, a timeout. A
data quality failure is not one of them.

- **`dbt_build`** runs `/opt/dbt-venv/bin/dbt build` as a child process, streams its output
  into the task log, and reads dbt's `run_results.json`.

  | dbt exit | meaning | task outcome |
  |---|---|---|
  | 0 | everything passed (warnings allowed) | succeeds with the summary |
  | 1 | a test or model failed | succeeds with the summary; the gate fails the run |
  | anything else, or no results file | dbt crashed or could not start | `DbtCrashError`; retried |

  The summary (an XCom) holds `exit_code`, the count per dbt status (`success`, `pass`, `warn`,
  `fail`, `error`, `skipped`), the sorted `failing` and `warnings` node ids, and
  `elapsed_seconds`. An unknown status counts as failing.
- **`quality_gate`** never retries. The run **fails** on any failing, erroring or skipped node,
  on a dbt exit other than 0, or when the extract found zero readings. The error lists every
  failing node. **Warnings pass**: the duplicate-copy warning is logged with its node id but
  does not fail the run. A passing run logs, for example:

  ```text
  quality gate passed: 78 pass, 8 success, 0 warn; 73456 readings
  ```

### When a run fails

- Nothing is written to MongoDB (it is only read) or Redis.
- **A failed extract** leaves the previous raw file in place and skips the manifest, dbt and
  the gate ([failure behaviour](#failure-behaviour)).
- **A failed data test** skips every model downstream of it, so those models, and their mart
  exports, keep the previous build's version. The raw snapshot of the failed run stays, and
  the manifest names it. Look at the `quality_gate` log for the failing node ids and the
  `dbt_build` log for dbt's own output. Then fix the data at the source, for example with
  `iip-reconcile` (docs/mongodb.md), and rerun.
- **A crashed dbt** is retried twice. After that, the run fails at `dbt_build`, and the gate
  does not run.

### Manual reruns

Every task is safe to repeat: each extract replaces a full snapshot, and dbt rebuilds every
model.

- **Full rerun:** trigger a new run with
  `docker compose exec airflow-scheduler airflow dags trigger iip_elt`, or use the UI.
- **From dbt onwards**, for example after fixing a dbt problem, without extracting again:

  ```bash
  docker compose exec airflow-scheduler airflow tasks clear iip_elt -t '^dbt_build$' -d -y
  ```

  `-d` also clears `quality_gate`, which then reads the earlier extract's reading count. Without
  `--start-date`/`--end-date` this clears the task in **every** run of the DAG, and
  `max_active_runs=1` reruns them one after the other. In the UI, clear `dbt_build` with
  "Downstream" on a single run instead.

### Running dbt on the host and in Airflow

`iip.duckdb` has one writer at a time (ADR-0001). Do not run `uv run poe dbt-build` while
`iip_elt` runs. After an Airflow build, the mart views in `iip.duckdb` point to container paths
(`/opt/iip/warehouse/marts/...`). Read the Parquet files directly from the host, or run the
host build, which points them back.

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
  - `event_type` is `failure` (the documented intervals, `iip-load-events`) or `anomaly` (the
    scorer, [scorer.md](scorer.md)). Any other type, or a document with a field its type does not
    have, fails the extract.
  - Nullable, filled for failures: `start`, `end`, `failure_type` and `severity`, plus the
    flattened `source` fields: `source_file`, `source_row`, `source_nr`, `source_failure`,
    `source_severity` and `source_report`.
  - Nullable, filled for anomalies: `event_id` (the scored reading), `score` (float64, finite),
    `model_name` and `model_version`. The anomaly's `sensor_data` is checked but not extracted;
    the readings snapshot has the values.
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
- **No manifest after a failure.** When either extract fails (after its retries),
  `write_manifest` does not run, so the manifest still names the last complete run.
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
- **Missing raw files** fail the build with DuckDB's "No files found" error. Run `iip_elt`
  first, as described above.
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
| `fct_sensor_daily_stats` | external | one row per machine, UTC day and sensor | the daily statistics, for the API |
| `fct_anomaly_events` | external | one row per anomaly record | the scorer's anomalies |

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
    `source_row`, `source_nr`, `source_failure`, `source_severity` and `source_report`, then
    `event_id`, `score` (double), `model_name` and `model_version` for anomalies.
  - `event_type` is tested to be `failure` or `anomaly`.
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
its DuckDB relation is a view over that file. These files are the exports the API reads
(ADR-0001: DuckDB has one writer; [api.md](api.md#get-apianalyticstrends)). A rebuild overwrites
them in place; a request that reads a half-written file gets 503 `analytics unavailable`, and a
later one succeeds once the build has finished. dbt does not create the marts folder: the repository has
`warehouse/marts/.gitkeep`, and a scratch `IIP_MARTS_DIR` must exist before the build. Empty marts are written as empty files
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
  `in_failure_window`, `anomaly_count` (anomaly records that day, 0 when none),
  `avg_oil_temperature`, `avg_motor_current`, `avg_reservoirs` and
  `comp_on_ratio`.
  - A failure interval overlaps a day when it starts before the next UTC midnight and ends at or
    after this one. Intervals without both ends are not counted.
  - **There are no health levels** (healthy, warning, failing): none is defined, so the dashboard
    shows separate facts instead ([limitations.md](limitations.md)).
- **`fct_sensor_daily_stats`**: the exported columns of `int_machine_daily_metrics`: `machine_id`,
  `reading_date`, `sensor` (lowercase), `sensor_kind`, `reading_count`, `min_value`, `max_value`,
  `avg_value` and `stddev_value` (sample, null with one reading). `/api/analytics/sensor-stats`
  combines the days of a range ([api.md](api.md#get-apianalyticssensor-stats)).
- **`fct_anomaly_events`**: `anomaly_id` (the record's `_id`), `event_id` (the scored reading),
  `machine_id`, `anomaly_at` (the reading time), `anomaly_date` (its UTC day), `score`,
  `model_name`, `model_version` and `in_failure_window` (the reading time lies within a
  documented failure interval of the machine, both ends inclusive).
  - `warn_anomaly_reading_not_in_snapshot` warns when an anomaly's `event_id` is not in
    `fct_sensor_readings`. The two collections are extracted one after the other, so a reading
    the processor wrote between them can be missing from the snapshot. It does not fail the
    build.

### Data quality tests

`dbt build` runs the tests in DAG order after each model. They live in the `schema.yml` files,
`dbt/tests/generic/` (`in_range`, `unique_combination`) and `dbt/tests/*.sql`. No dbt packages
are used, so the build needs no `dbt deps` and no network.

- **Null and unique:** keys and required columns are `not_null`; single-column grains are
  `unique`. Composite grains (measurement, daily metric, sensor day, machine health) use
  `unique_combination`.
- **Range:** the analog sensors are `in_range` of the `analog_bounds` var in `dbt_project.yml`,
  inclusive, equal to `iip_core.processing.ANALOG_BOUNDS` (a pytest keeps them equal). Digital
  sensors accept 0 and 1. Ratios are within 0..1, counts at least 1, and gaps, overlap counts and
  anomaly counts at least 0.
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
to MongoDB or Redis. In Airflow, `quality_gate` turns that result into a failed run
([retries and the quality gate](#retries-and-the-quality-gate)).

### Snapshot counts

The 2026-12-25 snapshot gives these counts (`Done. PASS=113 WARN=0 ERROR=0`):

| model | rows |
|---|---|
| `stg_sensor_readings` | 74,909 |
| `stg_machine_events` | 1,302 (4 failures, 1,298 anomalies) |
| `int_sensor_measurements` | 1,123,635 |
| `int_machine_daily_metrics` | 285 (19 UTC days × 15 sensors) |
| `dim_date` | 126 (2020-02-01 to 2020-06-05) |
| `dim_machine` | 1 |
| `fct_sensor_readings` | 74,909 |
| `fct_machine_health` | 19 (1 reading day overlaps a documented failure) |
| `fct_sensor_daily_stats` | 285, equal to `int_machine_daily_metrics` |
| `fct_anomaly_events` | 1,298 (435 within a failure interval), equal to the `machine_events` anomaly count |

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
- **ELT step and gate** (`services/pipeline/tests/test_elt.py`, part of `uv run poe check`): the
  summary and gate rules for every dbt status, real dbt runs on fixture files (a clean build
  passes; an out-of-range reading gives a summary the gate rejects; a missing project or dbt
  binary is a crash), and that the Airflow image pins the `uv.lock` dbt and duckdb versions.
- **The DAG file** is linted by ruff but not typechecked, because Airflow is not installed on
  the host. Check that it imports with
  `docker compose exec airflow-scheduler airflow dags list-import-errors`, and list its tasks
  with `airflow tasks list iip_elt`.

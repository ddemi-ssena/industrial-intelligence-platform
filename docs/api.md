# API

The FastAPI service in `services/api` serves the machines, their stored readings and anomalies, and
the live state to the dashboard. It only reads: MongoDB `sensor_readings` and `machine_events` for
history ([mongodb.md](mongodb.md)), Redis for the live state ([redis.md](redis.md)), and the
mart Parquet exports for analytics ([pipeline.md](pipeline.md)); it never opens DuckDB (ADR-0001). Every endpoint is `GET`. FastAPI serves the OpenAPI schema at `/openapi.json` and the interactive docs
at `/docs`.

## Running it

```bash
uv run --env-file .env iip-api              # http://127.0.0.1:8100
uv run --env-file .env iip-api --port 8101
cd frontend && npm run dev                  # dashboard on http://localhost:5173, proxies /api
```

Or in a container, with the dashboard on http://127.0.0.1:8090: `docker compose --profile app up -d`
([docker-compose.md](concepts/docker-compose.md)).

- **Port:** the default is 8100, not 8000. On the development machine, SSE responses on port 8000
  arrived only after about 15 s even with the opening comment, while other ports answered at
  once. An antivirus web traffic scan is the likely cause; it was not confirmed. If the
  stream on another port stays at "Connecting…", try `--port` with another port and change
  `frontend/vite.config.ts` to match.
- **Address:** it binds to `127.0.0.1` unless `--host` says otherwise. There is no auth, so do not
  expose it: the container binds to all of its own interfaces, but compose publishes the port on
  `127.0.0.1`. There is no CORS either, because the Vite servers and the container's nginx proxy
  `/api`, so the dashboard is same-origin.
- **Settings:** `MONGO_ROOT_USERNAME` and `MONGO_ROOT_PASSWORD` are required. `MONGO_HOST`, `MONGO_PORT`,
  `MONGO_DATABASE`, `REDIS_HOST`, `REDIS_PORT`, `IIP_MARTS_DIR` (the mart exports, default `warehouse/marts`)
  and `MLFLOW_TRACKING_URI` (the `ml` profile's registry) are optional. Invalid settings exit 1
  with a hint. The password never appears in a log line.
- **Dependencies down:** the API starts even when Redis or MongoDB is down; `/api/health` then
  reports `degraded`. Each Redis and MongoDB call times out after about 2 s. MLflow calls
  time out after 5 s without a retry: `iip-api` sets `MLFLOW_HTTP_REQUEST_TIMEOUT=5` and
  `MLFLOW_HTTP_REQUEST_MAX_RETRIES=0` unless the environment already sets them (MLflow's own
  defaults retry for about two minutes). A refused connection answers 503 in about 2 s.
- **Redis connection:** it connects as `iip-api`, so `iip-live-state --rebuild` (which refuses
  while `iip-processor` is connected) is not blocked by it.

## Dashboard use

The Overview page (`/`, [frontend/README.md](../frontend/README.md)) reads `/api/dashboard/summary`,
`/api/machines`, `/api/machines/{machine_id}/status`, `/api/analytics/trends`, `/api/anomalies`
and `/api/stream`. The Machine Monitoring page adds `/api/machines/{machine_id}` and its
`/readings`, the Anomaly Detection page `/api/models/performance`, and the Analytics and Reports
page `/api/analytics/sensor-stats`.

## `GET /api/health`

| Status | Body |
|---|---|
| 200 | `{"status": "ok", "checks": {"redis": "ok", "mongodb": "ok"}}` |
| 503 | `{"status": "degraded", "checks": {"redis": "ok", "mongodb": "unavailable"}}` (either check can fail) |

The body never contains error text. The log names only the exception type.

## `GET /api/machines`

The machine registry (`iip_core.machines`). It needs neither MongoDB nor Redis. The dataset has
one machine; a simulated one would carry `"simulated": true`.

```json
{"items": [{"machine_id": "METROPT_COMPRESSOR_01", "name": "MetroPT-3 air compressor",
            "source": "metropt3", "simulated": false}]}
```

## `GET /api/machines/{machine_id}`

The registry entry plus its sensors and the range of stored readings.

```json
{
  "machine_id": "METROPT_COMPRESSOR_01",
  "name": "MetroPT-3 air compressor",
  "source": "metropt3",
  "simulated": false,
  "sensors": {"analog": ["TP2", "TP3", "..."], "digital": ["COMP", "DV_eletric", "..."]},
  "first_reading": "2020-02-01T00:00:00Z",
  "last_reading": "2020-09-01T03:59:50Z"
}
```

| Field | Source |
|---|---|
| `sensors` | the event schema's analog and digital sensor names, in their order ([event-schema.md](event-schema.md)) |
| `first_reading`, `last_reading` | the oldest and newest stored `timestamp` in `sensor_readings` (index `machine_time_desc`), or `null` when none is stored |

There is no reading count: counting the time series per request does not fit the 2 s timeout.

## `GET /api/machines/{machine_id}/readings`

Stored readings, one page at a time. A reading can rarely have two identical physical copies, so
copies are collapsed on `event_id` to the canonical one: the lowest `token`, then the lowest `_id`
([ADR-0002](adr/0002-idempotent-timeseries-persistence.md)). Readings whose ledger entry is not `DONE` yet are
included; they are stored readings.

| Parameter | Default | Rule |
|---|---|---|
| `start` | none | inclusive lower bound, `YYYY-MM-DDTHH:MM:SSZ` |
| `end` | none | inclusive upper bound; `start` after `end` is 422 |
| `order` | `desc` | `desc` (newest first) or `asc` |
| `limit` | 100 | 1 to 1000 |
| `cursor` | none | the previous page's `next_cursor`: readings strictly after it in `order` |

```json
{
  "machine_id": "METROPT_COMPRESSOR_01",
  "order": "desc",
  "limit": 100,
  "items": [
    {"event_id": "mp3-...", "timestamp": "2020-06-05T10:00:00Z", "processing_version": "...",
     "sensors": {"TP2": -0.012, "...": 0, "COMP": 1}}
  ],
  "next_cursor": "2020-06-05T09:43:30Z"
}
```

- **Items** have the shape of the status endpoint's `latest_reading`: every analog sensor as a
  number, every digital one as `0`/`1`.
- **Paging:** `next_cursor` is the last item's timestamp while more readings match, otherwise
  `null`. Pass it back as `cursor` with the same `start`, `end` and `order`. One machine has one
  reading per timestamp, because the `event_id` is derived from both
  ([ADR-0004](adr/0004-event-identity.md)), so pages have no gap and no repeat, even while
  readings are inserted.
- **Cost:** a page reads at most `limit + 1` readings (plus their rare extra copies) through the
  `machine_time_desc` index. Long-range trends come from the dbt marts, not from paging here.

| Status | `detail` | When |
|---|---|---|
| 404 | `unknown machine: <id>` | the id is not in the registry (also for the details endpoint) |
| 422 | FastAPI's validation list | `limit` out of range, an unknown `order`, or `start`/`end`/`cursor` not in the form `YYYY-MM-DDTHH:MM:SSZ` |
| 422 | `<name> is not a valid timestamp: <value>` | the form is right but the date is impossible, e.g. `2020-02-30T00:00:00Z` |
| 422 | `start must not be after end` | |
| 503 | `history unavailable` | MongoDB cannot be reached or times out (also for the details endpoint) |
| 503 | `stored readings are invalid; run iip-reconcile` | a stored document the processor could not have written: a missing or mistyped `event_id`, `token`, `timestamp`, `processing_version` or sensor |

The log names only the exception type, or the `event_id` of an invalid document.

## `GET /api/anomalies`

The anomaly records the scorer stored in `machine_events` ([scorer.md](scorer.md),
[mongodb.md](mongodb.md#machine_events-regular-collection)), one page at a time. Failure records
are not included.

| Parameter | Default | Rule |
|---|---|---|
| `machine_id` | none (all machines) | a registered id; another is 404 |
| `start`, `end` | none | `YYYY-MM-DDTHH:MM:SSZ`, inclusive, on the reading time; `start` after `end` is 422 |
| `min_score` | none | a finite number; returns `score >= min_score` |
| `order` | `desc` | `desc` (newest first) or `asc`, on the reading time, then `anomaly_id` |
| `limit` | 100 | 1 to 1000 |
| `cursor` | none | the previous page's `next_cursor`, passed back unchanged |

```json
{
  "order": "desc",
  "limit": 100,
  "items": [
    {"anomaly_id": "anomaly:mp3-...", "event_id": "mp3-...", "machine_id": "METROPT_COMPRESSOR_01",
     "timestamp": "2020-06-05T10:00:00Z", "score": 0.73, "model_name": "iip_anomaly_detector",
     "model_version": "1", "sensors": {"TP2": -0.012, "...": 0, "COMP": 1}}
  ],
  "next_cursor": "MjAyMC0wNi0wNVQxMDowMDowMFp8YW5vbWFseTpt..."
}
```

- **Fields:** `sensors` holds the reading's 15 sensors as in the readings endpoint (stored as
  `sensor_data`). `model_version` is the version that first flagged the reading.
- **Scores:** higher is more anomalous, but scores from different model versions are not
  comparable, so `min_score` is meaningful within one version.
- **Paging:** two machines can have an anomaly at the same time, so pages are keyed on the
  reading time and then `anomaly_id`. `next_cursor` encodes that pair; treat it as opaque. It is
  `null` when no more anomalies match. Pass it back with the same filters and `order`.
- **Cost:** with `machine_id`, the `machine_time_desc` index serves the query. Without it, MongoDB
  sorts the matching anomaly records in memory; at this project's scale (one machine, tens of
  thousands of anomalies at most) that is fine. A page reads at most `limit + 1` records.

| Status | `detail` | When |
|---|---|---|
| 404 | `unknown machine: <id>` | the `machine_id` filter is not registered |
| 422 | FastAPI's validation list | `limit` out of range, an unknown `order`, a `min_score` that is not a finite number, or `start`/`end` not in the form `YYYY-MM-DDTHH:MM:SSZ` |
| 422 | `<name> is not a valid timestamp: <value>` | an impossible `start`/`end` date |
| 422 | `start must not be after end` | |
| 422 | `cursor is malformed` | the cursor was not produced by this endpoint |
| 503 | `history unavailable` | MongoDB cannot be reached or times out |
| 503 | `stored anomalies are invalid` | a record lacks a field of the anomaly schema or has the wrong type |

## `GET /api/machines/{machine_id}/status`

This is the live state of one machine, read from the current state version's keys
(`state:version`, then `v<n>:...`).

```json
{
  "machine_id": "METROPT_COMPRESSOR_01",
  "status": "online",
  "total_events": 73306,
  "anomaly_count": 1298,
  "last_update": "2026-12-21T10:43:24.123Z",
  "latest_reading": {
    "event_id": "mp3-...",
    "timestamp": "2020-04-01T00:00:10Z",
    "processing_version": "...",
    "sensors": {"TP2": -0.012, "...": 0, "COMP": 1}
  }
}
```

| Field | Source |
|---|---|
| `status` | `online` while `v<n>:machine:<id>:status` exists (the 60 s heartbeat), otherwise `offline` |
| `total_events` | `v<n>:dashboard:total_events`, or 0 when it is absent |
| `anomaly_count` | `v<n>:machine:<id>:anomaly_count` (the scorer's count, [redis.md](redis.md#anomaly-counters)), or 0 when it is absent |
| `last_update` | `v<n>:dashboard:last_update` (epoch ms, Redis server clock) as UTC ISO-8601 with milliseconds, or `null` |
| `latest_reading` | `v<n>:machine:<id>:latest_reading`, or `null` when it is absent. `sensors` has every analog sensor as a number and every digital one as `0`/`1`; `ts_ms` is not exposed |

| Status | `detail` | When |
|---|---|---|
| 404 | `unknown machine: <id>` | The id is not in the registry (`GET /api/machines`) |
| 503 | `live state unavailable` | Redis cannot be reached |
| 503 | `live state is invalid; run iip-live-state` | A value the processor could not have written: a bad `state:version`, a non-integer counter or a malformed reading hash |

## `GET /api/analytics/trends`

The daily rows of the `fct_machine_health` mart, read from `IIP_MARTS_DIR/fct_machine_health.parquet`
([pipeline.md](pipeline.md)). They are as fresh as the last `iip_elt` run, not live.

| Parameter | Default | Meaning |
|---|---|---|
| `machine_id` | every machine | a registered machine id |
| `start` | no bound | first day, inclusive, `YYYY-MM-DD` (UTC) |
| `end` | no bound | last day, inclusive, `YYYY-MM-DD` (UTC) |

```json
{
  "items": [
    {"machine_id": "METROPT_COMPRESSOR_01", "date": "2020-02-01", "reading_count": 1300,
     "first_reading": "2020-02-01T00:00:00Z", "last_reading": "2020-02-01T03:49:27Z",
     "max_gap_seconds": 902.0, "in_failure_window": false, "anomaly_count": 0,
     "avg_oil_temperature": 51.65, "avg_motor_current": 1.16, "avg_reservoirs": 8.94,
     "comp_on_ratio": 0.94}
  ],
  "updated_at": "2026-12-25T15:44:37Z"
}
```

| Field | Mart column and meaning |
|---|---|
| `date` | `reading_date`: the UTC day |
| `reading_count` | `day_reading_count`: readings that day |
| `first_reading`, `last_reading` | `first_reading_at`, `last_reading_at` |
| `max_gap_seconds` | the longest gap between consecutive readings that day; `null` with a single reading |
| `in_failure_window` | the day overlaps a documented failure interval |
| `anomaly_count` | anomaly records of the machine on that day (0 when none) |
| `avg_oil_temperature`, `avg_motor_current`, `avg_reservoirs` | daily means of `Oil_temperature`, `Motor_current`, `Reservoirs` |
| `comp_on_ratio` | share of readings with `COMP` = 1; `null` when there is none |
| `updated_at` | modification time of `fct_machine_health.parquet` (UTC, seconds): when the marts were last built |

Items are ordered by `date`, then `machine_id`. There is no paging: one row per machine and day is
small. A range with no rows gives `"items": []`.

| Status | `detail` | When |
|---|---|---|
| 404 | `unknown machine: <id>` | `machine_id` is not registered |
| 422 | FastAPI's validation list | `start`/`end` not in the form `YYYY-MM-DD` |
| 422 | `<name> is not a valid date: <value>` | an impossible date such as `2020-02-30` |
| 422 | `start must not be after end` | |
| 503 | `analytics not built; run the ELT chain` | `fct_machine_health.parquet` does not exist |
| 503 | `analytics unavailable` | the file cannot be read: corrupt, half-written, or without a column above |

## `GET /api/analytics/sensor-stats`

Statistics of each sensor over a range of days, one item per machine and sensor. They come from
the daily rows of the `fct_sensor_daily_stats` mart ([pipeline.md](pipeline.md)) in
`IIP_MARTS_DIR/fct_sensor_daily_stats.parquet`, so they are as fresh as the last `iip_elt` run.

The parameters are those of [`/api/analytics/trends`](#get-apianalyticstrends): `machine_id`,
`start` and `end` (inclusive UTC days). Without a range, every stored day counts.

```json
{
  "items": [
    {"machine_id": "METROPT_COMPRESSOR_01", "sensor": "TP2", "kind": "analog",
     "reading_count": 74909, "day_count": 19, "min": -0.03, "max": 10.6, "avg": 1.2,
     "stddev": 3.1}
  ],
  "updated_at": "2026-12-28T15:44:37Z"
}
```

The values only show the shape.

| Field | Meaning |
|---|---|
| `sensor`, `kind` | the event schema's sensor name ([event-schema.md](event-schema.md)); `analog` or `digital` |
| `reading_count`, `day_count` | readings, and days with readings, in the range |
| `min`, `max` | extremes over the range |
| `avg` | mean over all readings: daily means weighted by their reading counts. For a digital sensor, the share of readings at 1 |
| `stddev` | sample standard deviation over all readings, or `null` with a single one |
| `updated_at` | modification time of `fct_sensor_daily_stats.parquet` (UTC, seconds) |

- **Exact, not approximate:** `avg` and `stddev` equal those of the individual readings taken
  together. The variance adds the spread within each day to the spread between the daily means.
- **Order:** `machine_id`, then the event schema's sensor order (analog, then digital). A range
  with no rows gives `"items": []`.

| Status | `detail` | When |
|---|---|---|
| 404, 422 | as for the trends endpoint | an unregistered `machine_id`, a bad date, or `start` after `end` |
| 503 | `analytics not built; run the ELT chain` | `fct_sensor_daily_stats.parquet` does not exist |
| 503 | `analytics unavailable` | the file cannot be read, lacks a column, or holds an unknown sensor or a null count, minimum, maximum or mean |

## `GET /api/dashboard/summary`

The dashboard header in one call: the live totals from Redis and the historical totals from the
marts. Each part fails on its own; `errors` names a missing part.

```json
{
  "live": {
    "total_events": 74909,
    "anomaly_count": 1298,
    "last_update": "2026-12-25T14:18:50.192Z",
    "machines": [{"machine_id": "METROPT_COMPRESSOR_01", "status": "offline"}]
  },
  "history": {
    "reading_count": 74909,
    "anomaly_count": 1298,
    "failure_event_count": 4,
    "day_count": 19,
    "first_reading": "2020-02-01T00:00:00Z",
    "last_reading": "2020-06-05T13:59:58Z",
    "updated_at": "2026-12-25T15:44:37Z"
  },
  "errors": {}
}
```

| Field | Source |
|---|---|
| `live.total_events` | `v<n>:dashboard:total_events`, or 0 when it is absent |
| `live.anomaly_count` | `v<n>:dashboard:anomaly_count` (every machine), or 0 when it is absent |
| `live.last_update` | `v<n>:dashboard:last_update` as UTC ISO-8601 with milliseconds, or `null` |
| `live.machines` | every registered machine, `online` while its heartbeat key exists, otherwise `offline` |
| `history.reading_count` | sum of `dim_machine.reading_count` |
| `history.anomaly_count` | rows of `fct_anomaly_events` |
| `history.failure_event_count` | sum of `dim_machine.failure_event_count` |
| `history.day_count` | rows of `fct_machine_health` (one per machine and day with readings) |
| `history.first_reading`, `history.last_reading` | earliest and latest reading over every machine, or `null` with no readings |
| `history.updated_at` | as in the trends endpoint |
| `errors` | `{}`, or `live` and/or `history` with the `detail` the part would have had on its own |

The two `anomaly_count` values differ while the scorer has written anomalies since the last ELT
run.

| Status | When |
|---|---|
| 200 | at least one part was read; a missing part is `null`, with its reason in `errors` |
| 503 | both parts are missing; the body has the same shape, with both `errors` |

`errors.live` is `live state unavailable` (Redis cannot be reached) or `live state is invalid; run
iip-live-state`. `errors.history` is `analytics not built; run the ELT chain` (a mart file does not
exist) or `analytics unavailable` (a mart file cannot be read). Empty marts give zeros and `null`
times, not an error.

## `GET /api/models/performance`

Every registered version of `iip_anomaly_detector`, with its run's metrics, read from the MLflow
registry ([mlflow.md](mlflow.md#anomaly-models-and-the-champion)). It takes no parameters and
never writes to MLflow.

```json
{
  "model_name": "iip_anomaly_detector",
  "champion_version": "1",
  "versions": [
    {"version": "2", "aliases": [], "is_champion": false, "status": "READY",
     "created_at": "2026-12-25T12:20:50.934Z", "run_id": "f896cbc6...", "family": "lof",
     "metrics": {"event_recall": 1.0, "false_positive_rate": 0.081, "threshold": 2.036, "...": 0}},
    {"version": "1", "aliases": ["champion"], "is_champion": true, "status": "READY",
     "created_at": "2026-12-25T12:18:16.407Z", "run_id": "531dbe8a...",
     "family": "isolation_forest",
     "metrics": {"event_recall": 1.0, "false_positive_rate": 0.008, "threshold": 0.6997, "...": 0}}
  ]
}
```

| Field | Source |
|---|---|
| `champion_version` | the version the `champion` alias points to, or `null` when no version has it |
| `version` | the registry's version number, as a string |
| `aliases` | the version's aliases, sorted; `is_champion` is `champion` in `aliases` |
| `status` | the registry's status as stored: `READY`, `PENDING_REGISTRATION` or `FAILED_REGISTRATION` |
| `created_at` | when the version was registered, UTC ISO-8601 with milliseconds |
| `run_id` | the run that produced the version, or `null` |
| `family` | the run's `family` param (`isolation_forest`, `lof`), or `null` |
| `metrics` | every metric of the run by name, latest value ([mlflow.md](mlflow.md#anomaly-models-and-the-champion) lists them). A NaN or infinite value is `null` |

- **Order:** highest version first. There is no paging: each training run adds two versions.
- **Missing run:** a version whose run was deleted keeps `run_id`, with `family: null` and
  `metrics: {}`.
- **No registered model:** 200 with `champion_version: null` and `versions: []`.
- **Freshness:** each request reads the registry: one call for the aliases, one for the versions
  and one per version for its run. Nothing is cached, so a moved alias shows at once.

| Status | `detail` | When |
|---|---|---|
| 503 | `model registry not configured; set MLFLOW_TRACKING_URI` | `MLFLOW_TRACKING_URI` is unset or blank |
| 503 | `model registry unavailable` | MLflow cannot be reached, times out, or answers with another error |

## `GET /api/stream`

This is a Server-Sent Events stream (`text/event-stream`, `Cache-Control: no-cache`) that relays
the `live:events` channel ([redis.md](redis.md#liveevents-channel)).

```text
: connected

event: reading
data: {"total_events": 1201, "newer": true, "event_id": "mp3-...", "machine_id": "...", "timestamp": "...", "sensors": {...}}

event: anomaly
data: {"anomaly_count": 1298, "anomaly_id": "anomaly:mp3-...", "event_id": "mp3-...", "score": 0.73, ...}

: keepalive
```

- **Events:** each published message becomes one event, and its text is sent verbatim.
  - A JSON object with an `anomaly_id` key (the scorer's anomaly message) is an `anomaly` event.
  - Every other message, including text that is not JSON, is a `reading` event, as before.
  - A message that is not UTF-8 is skipped.
  - Both message shapes are in [redis.md](redis.md#liveevents-channel).
- **Opening:** the stream starts with a `: connected` comment, so the response is under way at
  once. A proxy can hold the headers until the first body chunk; through the Vite dev proxy the
  browser otherwise saw the stream open only with the first keepalive.
- **Keepalive:** a `: keepalive` comment is sent after 15 s without a message.
- **No replay:** there are no event ids. Pub/sub is fire-and-forget, so a client that reconnects
  fetches the status endpoint (and `/api/anomalies`) again to catch up. The dashboard does that on every (re)connect and
  every 30 s.
- **Ending:** the stream ends when Redis fails; the browser's `EventSource` then reconnects. If
  Redis is down when the stream opens, the response is 503 `live state unavailable`.

## Tests

```bash
uv run poe test                                 # unit tests with fake clients
uv run --env-file .env pytest services/api      # plus live tests (core and ml profiles up)
```

The live tests use Redis database 15, a private pub/sub channel and a throwaway `iip_test_<hex>`
MongoDB database with a `sensor_readings` time series and a `machine_events` collection, which they
drop. They never touch Redis
database 0, the real `live:events` channel, or the `iip` data. The analytics and summary tests
write mart Parquet files into pytest's temporary folder; no test reads `warehouse/`. The model
performance live test registers two versions of a throwaway `iip_test_<hex>` model in MLflow and
deletes it afterwards; it never touches `iip_anomaly_detector`, and it is skipped without
`MLFLOW_TRACKING_URI`.

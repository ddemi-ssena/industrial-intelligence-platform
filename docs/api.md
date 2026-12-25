# API

The FastAPI service in `services/api` serves the machines, their stored readings and anomalies, and
the live state to the dashboard. It only reads: MongoDB `sensor_readings` and `machine_events` for
history ([mongodb.md](mongodb.md)) and Redis for the live state ([redis.md](redis.md)). Every endpoint is `GET`. FastAPI serves the OpenAPI schema at `/openapi.json` and the interactive docs
at `/docs`.

## Running it

```bash
uv run --env-file .env iip-api              # http://127.0.0.1:8100
uv run --env-file .env iip-api --port 8101
cd frontend && npm run dev                  # dashboard on http://localhost:5173, proxies /api
```

- **Port:** the default is 8100, not 8000. On the development machine, SSE responses on port 8000
  arrived only after about 15 s even with the opening comment, while other ports answered at
  once. An antivirus web traffic scan is the likely cause; it was not confirmed. If the
  stream on another port stays at "Connecting…", try `--port` with another port and change
  `frontend/vite.config.ts` to match.
- **Address:** it binds to `127.0.0.1` only. There is no auth and no CORS, because the Vite dev
  and preview servers proxy `/api`, so the dashboard is same-origin.
- **Settings:** `MONGO_ROOT_USERNAME` and `MONGO_ROOT_PASSWORD` are required. `MONGO_PORT`,
  `MONGO_DATABASE` and `REDIS_PORT` are optional. Invalid settings exit 1 with a hint. The
  password never appears in a log line.
- **Dependencies down:** the API starts even when Redis or MongoDB is down; `/api/health` then
  reports `degraded`. Each Redis and MongoDB call times out after about 2 s.
- **Redis connection:** it connects as `iip-api`, so `iip-live-state --rebuild` (which refuses
  while `iip-processor` is connected) is not blocked by it.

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
uv run --env-file .env pytest services/api      # plus live tests (core profile up)
```

The live tests use Redis database 15, a private pub/sub channel and a throwaway `iip_test_<hex>`
MongoDB database with a `sensor_readings` time series and a `machine_events` collection, which they
drop. They never touch Redis
database 0, the real `live:events` channel, or the `iip` data.

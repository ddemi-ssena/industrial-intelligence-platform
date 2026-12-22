# API

The FastAPI service in `services/api` serves the live state to the dashboard. It only reads: Redis
for the live state ([redis.md](redis.md)) and, for now, MongoDB only to report health. Every
endpoint is `GET`. FastAPI serves the OpenAPI schema at `/openapi.json` and the interactive docs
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

## `GET /api/machines/{machine_id}/status`

This is the live state of one machine, read from the current state version's keys
(`state:version`, then `v<n>:...`).

```json
{
  "machine_id": "METROPT_COMPRESSOR_01",
  "status": "online",
  "total_events": 73306,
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
| `last_update` | `v<n>:dashboard:last_update` (epoch ms, Redis server clock) as UTC ISO-8601 with milliseconds, or `null` |
| `latest_reading` | `v<n>:machine:<id>:latest_reading`, or `null` when it is absent. `sensors` has every analog sensor as a number and every digital one as `0`/`1`; `ts_ms` is not exposed |

| Status | `detail` | When |
|---|---|---|
| 404 | `unknown machine: <id>` | The id is not a known machine. There is one for now, `METROPT_COMPRESSOR_01`; the machine list is feature 20 |
| 503 | `live state unavailable` | Redis cannot be reached |
| 503 | `live state is invalid; run iip-live-state` | A value the processor could not have written: a bad `state:version`, a non-integer counter or a malformed reading hash |

## `GET /api/stream`

This is a Server-Sent Events stream (`text/event-stream`, `Cache-Control: no-cache`) that relays
the `live:events` channel ([redis.md](redis.md#liveevents-channel)).

```text
: connected

event: reading
data: {"total_events": 1201, "newer": true, "event_id": "mp3-...", "machine_id": "...", "timestamp": "...", "sensors": {...}}

: keepalive
```

- **Events:** each published message becomes one `reading` event, and its JSON is sent verbatim.
  A message that is not UTF-8 is skipped.
- **Opening:** the stream starts with a `: connected` comment, so the response is under way at
  once. A proxy can hold the headers until the first body chunk; through the Vite dev proxy the
  browser otherwise saw the stream open only with the first keepalive.
- **Keepalive:** a `: keepalive` comment is sent after 15 s without a message.
- **No replay:** there are no event ids. Pub/sub is fire-and-forget, so a client that reconnects
  fetches the status endpoint again to catch up. The dashboard does that on every (re)connect and
  every 30 s.
- **Ending:** the stream ends when Redis fails; the browser's `EventSource` then reconnects. If
  Redis is down when the stream opens, the response is 503 `live state unavailable`.

## Tests

```bash
uv run poe test                                 # unit tests with fake clients
uv run --env-file .env pytest services/api      # plus live tests (core profile up)
```

The live tests use Redis database 15 and a private pub/sub channel, and only ping MongoDB. They
never touch Redis database 0, the real `live:events` channel, or the `iip` data.

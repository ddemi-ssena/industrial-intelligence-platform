# frontend

React + TypeScript + Vite dashboard for the Industrial Intelligence Platform.

```bash
npm ci            # install exactly what package-lock.json pins
npm run dev       # dev server at http://localhost:5173
npm run lint      # ESLint
npm test -- --run # Vitest, single run
npm run build     # type-check (tsc -b) + production build
```

On Windows, run Vitest from a working directory with an uppercase drive letter (`C:\...`, as
PowerShell's `Set-Location "C:\..."` gives). From `c:\...` Vitest loads two copies of itself and
every file fails with "Vitest failed to find the current suite".

The dev and preview servers proxy `/api` to the API on http://127.0.0.1:8100 (`uv run --env-file
.env iip-api`, see `docs/api.md`), so the dashboard is same-origin.

## Pages

Routing uses `react-router` with real paths; `vite dev` and `vite preview` serve `index.html` for
any path.

| Path | Page |
|---|---|
| `/` | Overview |
| `/machines/:machineId` | Machine Monitoring (the nav's "Machine" link opens `METROPT_COMPRESSOR_01`; the Overview links each machine name) |
| `/anomalies` | Anomaly Detection |
| `/analytics` | Analytics and Reports |
| anything else | Page not found, with a link back to the Overview |

### Overview (`/`)

One `/api/stream` connection feeds the live sections. Each live section refetches on every
stream (re)connect, because pub/sub drops what a disconnected client missed.

| Section | Reads | Live updates |
|---|---|---|
| Key figures, Live | `/api/dashboard/summary` (`live`), `/api/machines` for names and the Simulated label | `reading`: total readings and status; `anomaly`: total anomalies + 1; refetched every 30 s |
| Key figures, Historical | `/api/dashboard/summary` (`history`, from the marts) | none |
| Machine status | `/api/machines/{id}/status` | `reading` deltas; refetched every 30 s |
| Daily trends | `/api/analytics/trends?machine_id=` (marts) | none; marts change only when the ELT chain runs |
| Recent anomalies | `/api/anomalies?limit=10` | `anomaly` events, added at the top (10 at most) |

- **Live and historical:** a green "Live" badge marks data from Redis and MongoDB, a grey
  "Historical" badge data from the marts, with the time they were built.
- **States:** every section has its own loading, empty and error state. Key figures keep the part
  that loaded when the other one fails. Daily trends say the marts are not built yet when the API
  answers `analytics not built; run the ELT chain`.
- **No rollback:** a refetch that started before newer stream events never lowers a live counter.
- **Charts:** plain SVG (`src/charts.tsx`), with one series per chart and one y axis. A line joins
  only consecutive days, so a gap in the data stays visible. Failure-window days are hatched and
  named in the legend, and each chart has its data as a table under "Show the data as a table".
- **Colours:** the tokens in `src/index.css` are defined for light and dark schemes. Each records
  its contrast ratio: text is at least 4.5:1, marks and borders at least 3:1.

### Machine Monitoring (`/machines/:machineId`)

One machine, with its own `/api/stream` connection. The id comes from the URL: it is shown as
text only and encoded in every API URL.

| Section | Reads | Live updates |
|---|---|---|
| Machine (identity) | `/api/machines/{id}`: name, source, Simulated or "Recorded dataset, replayed", sensors, stored range | none |
| Machine status | `/api/machines/{id}/status`, with the compressor state from `COMP` (0: under load, 1: off or offloaded; [data profile](../docs/reports/data-profile.md)) | `reading` deltas of this machine; refetched on every (re)connect and every 30 s |
| Health indicators, Live | the status: heartbeat and the machine's anomaly count | `anomaly` events of this machine: + 1, never lowered by a refetch |
| Health indicators, Historical | `/api/analytics/trends?machine_id=` (marts): days overlapping a documented failure window, the latest day's longest gap | none |
| Reading history | `/api/machines/{id}/readings?order=desc&limit=50`, "Load older readings" with `next_cursor` | none; "Refresh" refetches the first page |

- **Health:** the indicators are separate facts with their sources. There is no combined healthy,
  warning or failing level, because none is defined yet.
- **Unknown machine:** a 404 from `/api/machines/{id}` shows only "Unknown machine: <id>" and a
  link back to the Overview.
- **States:** every section has its own loading, empty and error state with Retry. A failed "Load
  older readings" keeps the rows already shown.

### Anomaly Detection (`/anomalies`)

One `/api/stream` connection. The list is live; the trends come from the marts.

| Section | Reads | Live updates |
|---|---|---|
| Anomalies | `/api/anomalies?order=desc&limit=50`, "Load older anomalies" with the opaque `next_cursor`; `/api/machines` for names and the Simulated label | `anomaly` events merged in; the first page refetched and merged on every (re)connect |
| Sensor context | the selected anomaly's `sensors` (a live event's `sensor_data`), with a link to its machine page | follows the list |
| Model | `/api/models/performance`: the champion and every version with event recall, false positive rate and threshold | none; Retry reads the registry again |
| Anomaly trends | `/api/analytics/trends?machine_id=` (marts): anomalies per day, failure-window days hatched | none |

- **Order:** one merge (`mergeAnomalies`) de-duplicates by `anomaly_id` and keeps the API's order,
  reading time then `anomaly_id`, newest first, so live events and refetches never drop the older
  pages already loaded.
- **Champion:** a row whose model version is the registry's champion says "(champion)". Scores
  from different versions are not comparable.
- **States:** without `MLFLOW_TRACKING_URI` the model section says so instead of failing; every
  section has its own loading, empty and error state with Retry, and a failed "Load older
  anomalies" keeps the rows already shown.

### Analytics and Reports (`/analytics`)

Stored history only: no `/api/stream` connection. The data changes with an ELT run (the marts) or
a training run (the models).

| Section | Reads |
|---|---|
| Daily metrics, Failure-window days compared, Anomaly trends | one `/api/analytics/trends?machine_id=` request (marts) |
| Sensor statistics | `/api/analytics/sensor-stats?machine_id=` (marts): all 15 sensors over every stored day |
| Model | `/api/models/performance`, the same section as on Anomaly Detection |

- **Comparison:** days overlapping a documented failure window against all other days. Means are
  weighted by each day's readings, and anomalies are counted per 1,000 readings, because days hold
  very different numbers of readings. The section says how many days each group has. It describes
  the data; it does not test significance.
- **States:** the trends and the sensor statistics load, fail and retry separately. Until the marts
  are built, both say so.

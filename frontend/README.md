# frontend

React + TypeScript + Vite dashboard for the Industrial Intelligence Platform.

```bash
npm ci            # install exactly what package-lock.json pins
npm run dev       # dev server at http://localhost:5173
npm run lint      # ESLint
npm test -- --run # Vitest, single run
npm run build     # type-check (tsc -b) + production build
```

The dev and preview servers proxy `/api` to the API on http://127.0.0.1:8100 (`uv run --env-file
.env iip-api`, see `docs/api.md`), so the dashboard is same-origin.

## Pages

Routing uses `react-router` with real paths; `vite dev` and `vite preview` serve `index.html` for
any path. Features 23-25 add `/machines/:machineId`, `/anomalies` and `/analytics`.

| Path | Page |
|---|---|
| `/` | Overview |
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

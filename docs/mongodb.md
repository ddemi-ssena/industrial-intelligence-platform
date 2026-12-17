# MongoDB collections

All collections live in the database named by `MONGO_DATABASE` (default `iip`). The one-shot
`mongo-init` compose service creates them when the `core` profile starts, using
[`infra/compose/mongo/init-collections.js`](../infra/compose/mongo/init-collections.js).
Persistence rules are in [ADR-0002](adr/0002-idempotent-timeseries-persistence.md).

## Setup and re-running

- `docker compose --profile core up -d` runs `mongo-init` after MongoDB is healthy. It exits 0 and
  prints one line per collection.
- The script is idempotent:
  - a missing collection is created;
  - an existing one keeps its data, has its validator re-applied (`collMod`) and has any missing
    indexes added.
- An existing collection with incompatible options makes it exit 1 and name the mismatch. Two
  cases count as incompatible:
  - a regular collection where a time series is expected;
  - a different `timeField`, `metaField` or granularity.

  Nothing is dropped or changed in that case.
- Re-run it alone with `docker compose --profile core up -d mongo-init`. Inspect the result with
  `docker compose --profile core logs mongo-init`.
- Credentials come from `.env` (`MONGO_ROOT_USERNAME`, `MONGO_ROOT_PASSWORD`). The script reads
  them from its environment, so they never appear on a command line.

Validators use `validationLevel: "strict"` and `validationAction: "error"`. A rejected write
fails with code 121.

## sensor_readings (time series, source of truth)

`timeField: "timestamp"`, `metaField: "meta"`, `granularity: "seconds"` (the data has a 10 s
cadence). One document per physical copy of a reading:

| field | type | notes |
|---|---|---|
| `timestamp` | date | original reading time (UTC) |
| `meta` | `{machine_id: string, source: string}` | metaField |
| `event_id` | string `^mp3-[0-9a-f]{32}$` | logical identity ([ADR-0004](adr/0004-event-identity.md)) |
| `token` | long or int, at least 1 | fencing token of the ledger claim that wrote the copy |
| `processing_version` | string | from the processed event |
| `TP2`, `TP3`, `H1`, `DV_pressure`, `Reservoirs`, `Oil_temperature`, `Motor_current` | double | analog values, unchanged |
| `COMP`, `DV_eletric`, `Towers`, `MPG`, `LPS`, `Pressure_switch`, `Oil_level`, `Caudal_impulses` | int 0 or 1 | digital values |

No other fields are allowed.

**No database validator.** MongoDB 8.0.40 rejects validators on time series collections. This
was measured on a throwaway database:

- `createCollection` fails with "'timeseries' is not allowed with 'validator'";
- `collMod` fails with "option not supported on a time-series collection: validator".

The shape above is therefore enforced in code, on the processor's single write path (feature
7b). The init script keeps it as a reference (`sensorReadingsSchema()`) and logs
"no validator (enforced in code)".

Unique indexes are not supported either, so one document per `event_id` cannot be enforced.
Readers collapse copies on `event_id` (ADR-0002).

Indexes:

- `event_id_1` `{event_id: 1}`: deduplication, takeover checks and reconciliation.
- `machine_time_desc` `{"meta.machine_id": 1, timestamp: -1}`: latest reading and history per
  machine.
- `meta_1_timestamp_1`: created by MongoDB automatically.

## ingest_ledger (regular collection)

The lease and fencing record per event (ADR-0002, written from feature 7b):

| field | type |
|---|---|
| `_id` | the `event_id` |
| `state` | `CLAIMED`, `PERSISTED` or `DONE` |
| `owner` | non-empty string, the processor instance holding the lease |
| `token` | long or int, at least 1; incremented by every claim |
| `lease_until` | date, set from the server clock |
| `persisted_token` | long, int or null |

`persisted_token` is optional; all other fields are required and no others are allowed. There
is no secondary index yet.

## data_quality_logs (regular collection)

One document per distinct DLQ record. The fields are described in
[event-schema.md](event-schema.md#data_quality_logs-mongodb). The validator requires:

- every field except `record` / `record_text`, with its type;
- `stage` limited to its three values;
- `dlq` as `{partition: int, offset: int|long}`;
- exactly one of `record` (object) and `record_text` (string).

Indexes:

- `logged_at_desc` `{logged_at: -1}`
- `event_id_1` `{event_id: 1}`

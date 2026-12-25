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

The shape above is therefore enforced in code: every document is built by
`iip_core.processing.reading_document`, on the processor's single write path. The init script
logs "no validator (enforced in code)".

Unique indexes are not supported either, so one document per `event_id` cannot be enforced.
Readers collapse copies on `event_id` (ADR-0002).

Indexes:

- `event_id_1` `{event_id: 1}`: deduplication, takeover checks and reconciliation.
- `machine_time_desc` `{"meta.machine_id": 1, timestamp: -1}`: latest reading and history per
  machine.
- `meta_1_timestamp_1`: created by MongoDB automatically.

## ingest_ledger (regular collection)

The lease and fencing record per event (ADR-0002), written by the processor:

| field | type |
|---|---|
| `_id` | the `event_id` |
| `state` | `CLAIMED`, `PERSISTED` or `DONE` |
| `owner` | non-empty string, the processor instance holding the lease |
| `token` | long or int, at least 1; incremented by every claim |
| `lease_until` | date, set from the server clock |
| `persisted_token` | long, int or null |

`persisted_token` is optional; all other fields are required and no others are allowed. There
is no secondary index: every ledger query is by `_id`.

How the processor uses it, per batch (one bulk operation per step):

1. **Claim.** An upsert filtered on `{_id, state: {$ne: "DONE"}}` with a pipeline update takes
   an entry that is new, past `lease_until`, or already held by the same owner. It sets
   `state: CLAIMED`, `owner`, `token + 1` and `lease_until = $$NOW + 60 s`; any other entry is
   rewritten unchanged. The lease rule sits in the pipeline (`$cond`) because MongoDB rejects
   `$expr` in an upsert's filter (code 224, measured on 8.0.40). A duplicate-key error means
   the entry is `DONE`. A follow-up read returns every entry's owner and token, which tells a
   fresh claim, a takeover and a foreign live lease apart.
2. **Insert** the reading documents into `sensor_readings` with `j: true`. A takeover (an entry
   claimed before) first checks `event_id` for an existing copy and inserts only if there is
   none.
3. **PERSISTED**, then **DONE**, each conditional on `{owner, token}` (fencing). An entry
   that no longer matches has been taken over; the processor retries the batch.

Owners are `<hostname>:<pid>:<8 hex>`, unique per processor run and logged at startup. A
foreign live lease makes the processor back off and retry until the lease expires. Before it
backs off, it releases the claims it took in that call (`lease_until` set just before `$$NOW`,
fenced on `{owner, token}`), so two processors that split a batch cannot keep extending each
other's leases. It does the same with the claims it still holds after losing a fencing check.

## Reconciliation

`uv run --env-file .env iip-reconcile` checks `sensor_readings` against ADR-0002. It is
read-only unless `--repair` is given.

- **Detection.** It finds duplicate groups: more than one physical copy of an `event_id`. Each
  group is classified:
  - `identical`: every field apart from `_id` and `token` is equal;
  - `conflict`: anything else, which indicates a bug.

  It also counts DONE `ingest_ledger` entries that have no copy at all, which would break the
  guarantee.
- **Canonical copy:** the lowest `token`, then the lowest `_id`.
- **`--repair`.** It touches identical groups only (`--limit-groups N` caps a run). It deletes
  each non-canonical copy it planned by `{event_id, token, _id}`, one document per delete.

  No filter ever matches the canonical copy, or a copy that arrived after the plan, so every
  event keeps a copy even while the processor runs. A delete that removes more than planned
  stops the run.
- **Verification after repair.** Each group is re-read. A group whose only remaining copy is
  the canonical one counts as `verified`. One that gained a copy meanwhile counts as
  `unverified` and is picked up by the next run.
- **Output.** One `summary: key=value ...` line, then up to 20 example groups.

  | Exit code | Meaning |
  |---|---|
  | 0 | Clean |
  | 1 | Error |
  | 3 | A conflict group or a DONE entry without a copy needs a human |

## machine_events (regular collection)

Machine-level events of two types. The validator holds one schema per type (`oneOf`), and a
record must match exactly one of them; each schema requires every field it lists and allows no
other.

- **`failure`:** the four documented failure intervals, loaded by `iip-load-events` from
  [`data/reference/failure_intervals.csv`](../data/reference/failure_intervals.csv).
- **`anomaly`:** one record per reading the online scorer flagged ([scorer.md](scorer.md)).

**Failure records**

| field | type | notes |
|---|---|---|
| `_id` | string `failure:<machine_id>:<row>` | deterministic, so loading again is safe |
| `machine_id` | string | `METROPT_COMPRESSOR_01`; the file names no machine |
| `event_type` | `failure` | |
| `timestamp` | date | equal to `start`, for time-ordered queries across event types |
| `start`, `end` | date | the interval; the file gives no timezone, so it is read as UTC like the readings ([ADR-0004](adr/0004-event-identity.md)); `end > start` |
| `failure_type`, `severity` | string `^[a-z0-9_]+$` | normalised: `Air leak` and `Air Leak` both become `air_leak`, `High stress` becomes `high_stress` |
| `source` | `{file, row, source_nr, failure, severity, report}` | the file's values exactly as written; `row` is an int |

- **Maintenance notes stay text.** `source.report` holds notes such as "Maintenance on 8Jun at
  16:00" verbatim; they are not separate events. They have no year, and row 2 names a
  maintenance date (30 Apr) before its failure (29 May).
- **Validator.** Every field above is required and no other is allowed.

**Anomaly records** (`iip_core.anomalies.anomaly_document`). They carry no wall-clock time, so
writing the same anomaly again produces the same document.

| field | type | notes |
|---|---|---|
| `_id` | string `anomaly:<event_id>` | one anomaly per reading; a repeated insert is a duplicate key, which the scorer treats as success |
| `machine_id` | string | the reading's |
| `event_type` | `anomaly` | |
| `timestamp` | date | the reading's time |
| `event_id` | string `mp3-` + 32 hex | the scored reading in `sensor_readings` |
| `score` | double | finite; higher is more anomalous |
| `model_name`, `model_version` | string, non-empty | the version that first flagged the reading; a later champion does not rewrite it |
| `sensor_data` | object | the 15 sensors: analogs as doubles, digitals as int `0`/`1`; no other field |
- **Index:** `machine_time_desc` `{machine_id: 1, timestamp: -1}`.

**Loading.** `uv run --env-file .env iip-load-events` (from the repository root; `--file` picks
another CSV):

- It reads the file with `iip_dataset.reference.load_failure_intervals` and upserts each record
  by `_id`. A record that equals the stored one is not written, so a repeat run reports
  `unchanged=4`.
- It never deletes. A failure record whose `_id` is not in the file is reported as `stale`.
- **Output:** one `summary: database=... file=... records=4 inserted=N updated=N unchanged=N
  stale=N` line, then one `stale: <_id>` line per stale record.

  | Exit code | Meaning |
  |---|---|
  | 0 | Every record is stored; none is stale |
  | 1 | Error: settings, MongoDB, a missing or invalid file (including repeated row numbers), or a validator rejection |
  | 3 | Stale failure records need a human |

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

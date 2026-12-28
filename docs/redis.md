# Redis live state

Redis holds the dashboard's live state: current values, counters and a pub/sub feed. All of it is
derived from MongoDB and can be rebuilt; history is never read from Redis
([ADR-0003](adr/0003-redis-derived-state.md)). The processor writes it between PERSISTED and
DONE in the ledger protocol ([ADR-0002](adr/0002-idempotent-timeseries-persistence.md), step 4).
The online scorer writes the anomaly counters after storing each anomaly in MongoDB
([scorer.md](scorer.md)).

## Server

- Compose runs `redis:7.4.12-alpine` with `maxmemory 512mb`, `maxmemory-policy noeviction` and
  `appendonly yes`, bound to `127.0.0.1:${REDIS_PORT:-6379}`. There is no password; the port is
  reachable from this machine only.
- The processor connects to `REDIS_HOST` (default `127.0.0.1`; `redis` in the containers) on
  `REDIS_PORT` (default 6379), database 0, with 5 s connect and socket timeouts. It checks
  Redis at startup and exits 1 with a hint when Redis is unreachable.

## Keys

`<n>` is the state version read from `state:version`. When that key is missing the version is 1.
Only the rebuild writes it; the processor never does.

| Key | Type | Written | TTL |
|---|---|---|---|
| `applied:reading:<event_id>` | string `1` | once per event (`SET NX`) | 24 h |
| `v<n>:dashboard:total_events` | integer | `INCR` once per newly applied event | none |
| `v<n>:dashboard:last_update` | epoch milliseconds (Redis server clock) | every applied event | none |
| `v<n>:machine:<machine_id>:latest_reading` | hash | only when the event is newer | none |
| `v<n>:machine:<machine_id>:status` | string `online` | every applied event | 60 s |
| `applied:anomaly:<event_id>` | string `1` | once per anomaly (`SET NX`), by the scorer | 24 h |
| `v<n>:machine:<machine_id>:anomaly_count` | integer | `INCR` once per newly counted anomaly | none |
| `v<n>:dashboard:anomaly_count` | integer | `INCR` once per newly counted anomaly | none |

A missing counter means 0.

**`latest_reading` hash:** every value is a string.

- `event_id`;
- `timestamp`, in the wire form `YYYY-MM-DDTHH:MM:SSZ`;
- `ts_ms`, the epoch milliseconds of `timestamp`, used for the newer-only check;
- `processing_version`;
- one field per sensor: analogs as Python `repr(float)`, which round-trips exactly, and digitals
  as `0`/`1`.

**Status:** `online` means a reading was applied within the last 60 s of wall-clock time, and an
absent key means `offline`. There are no health levels
(healthy, warning, failing); see [limitations.md](limitations.md).

## Apply script

There is one Lua script per event, and every event of a batch goes in one non-transactional
pipeline. Redis runs each script atomically. The script:

1. Resolves `state:version`. A value that is not a positive integer is an error that stops the
   processor.
2. Runs `SET applied:reading:<event_id> 1 NX EX 86400`. If the marker already exists, the script
   returns 0 and changes nothing. Retries, redeliveries and a second processor's takeover are
   therefore no-ops.
3. Increments `total_events`.
4. Replaces `latest_reading` only when the event's `ts_ms` is newer, or when the hash is absent.
5. Sets `status` and `last_update`, then publishes the delta and returns 1.

A batch that fails partway through is retried as a whole, and the markers skip the events that
were already applied. The script has a `#!lua` shebang without `allow-oom`, so when Redis is full
it rejects the whole script before it runs.

## Anomaly counters

The scorer (client name `iip-scorer`) runs one Lua script per anomaly, all of a batch in one
non-transactional pipeline, after the anomaly is stored in MongoDB:

1. It resolves `state:version` like the apply script; a value that is not a positive integer
   stops the scorer.
2. It runs `SET applied:anomaly:<event_id> 1 NX EX 86400`. If the marker exists it returns 0
   and changes nothing, so retries and rescored batches never inflate a counter.
3. It increments the machine's and the dashboard's `anomaly_count`.
4. It publishes the anomaly on `live:events` ([below](#liveevents-channel)) and returns 1.

The scorer passes the `sensor.anomalies` JSON to the script, which only puts the machine's new
count in front of it, so Lua never re-encodes the floats. Like the apply script it has a `#!lua`
shebang without `allow-oom`, so a full Redis rejects it before it runs.

## `live:events` channel

The channel carries two kinds of JSON object. A subscriber tells them apart by the `anomaly_id`
key, which only anomaly messages have.

**Reading delta.** The processor publishes one per newly applied event:

```json
{"total_events": 1201, "newer": true, "event_id": "mp3-...", "machine_id": "METROPT_COMPRESSOR_01",
 "timestamp": "2020-04-01T00:00:10Z", "sensors": {"TP2": -0.012, "COMP": 1, "...": 0}}
```

- `total_events` is the counter after this event.
- `newer` says whether `latest_reading` was replaced.
- `sensors` holds the analog values as numbers, at full precision, and the digital values as `0`/`1`.

**Anomaly.** The scorer publishes one per newly counted anomaly
([anomaly counters](#anomaly-counters)):

```json
{"anomaly_count": 1298, "anomaly_id": "anomaly:mp3-...", "event_id": "mp3-...",
 "machine_id": "METROPT_COMPRESSOR_01", "timestamp": "2020-06-05T10:00:00Z", "score": 0.73,
 "model_name": "iip_anomaly_detector", "model_version": "1", "sensor_data": {"TP2": -0.012, "...": 0}}
```

- `anomaly_count` is the machine's `anomaly_count` after this increment.
- The rest is byte for byte the `sensor.anomalies` value
  ([event-schema.md](event-schema.md#anomaly-message)).

Pub/sub is fire-and-forget. A subscriber that was offline misses messages, and it reads the keys,
or `/api/anomalies`, instead.

## Failures

| Situation | Processor behavior |
|---|---|
| Redis unreachable or a command times out | Retryable. The batch backs off and retries; it stays PERSISTED, and nothing is marked DONE, published or committed. |
| Redis full (`OOM` under `noeviction`) | Retryable, logged as "Redis is full". The batch waits until memory is freed. |
| Any other Redis error (e.g. a script error, a bad `state:version`) | Fatal. The processor stops without committing. |

## Drift check and rebuild

Redis can still end up wrong:

- an event that stays PERSISTED-not-DONE for longer than the 24 h marker TTL is counted again on
  its retry;
- readings that were DONE before the live state existed are not counted;
- a Redis crash can lose about the last second of applies (`appendfsync everysec`) whose events
  are already DONE;
- someone flushes Redis or edits a key;
- the scorer stores an anomaly, then stops before counting it, and after the restart rescores
  that reading as `transition` ([scorer.md](scorer.md#consumer-group-and-order)), so it is never
  counted; or an anomaly retried after its 24 h marker expired is counted twice.

`iip-live-state` finds all of these, and `--rebuild` repairs them. Nothing runs either of them
automatically yet.

```bash
uv run --env-file .env iip-live-state             # compare only; changes nothing
uv run --env-file .env iip-live-state --rebuild   # stop iip-processor and iip-scorer first
```

| Exit code | Meaning |
|---|---|
| 0 | Redis matches MongoDB (after the rebuild, with `--rebuild`) |
| 1 | Error, or the rebuild was refused |
| 3 | Drift: one `drift: ...` line per problem |

**What Redis should hold.** The state covers exactly the events whose `ingest_ledger` entry is
DONE. Any other event is still to be retried, and that retry applies it.

- `total_events` is the number of DONE entries.
- `latest_reading` is the newest DONE reading of each machine, from its canonical copy (lowest
  `token`, then lowest `_id`).
- `anomaly_count` of each machine, and the dashboard's, is the number of `machine_events`
  records with `event_type: "anomaly"` for it (all machines for the dashboard).
- `status` and `last_update` are not checked, because MongoDB cannot confirm them.
- Whether DONE entries really have a copy is `iip-reconcile`'s job
  ([mongodb.md](mongodb.md#reconciliation)).

**Drift check.** It is safe while the processor runs. It reads Redis, then MongoDB, then Redis
again, and reports drift only when events in flight cannot explain the difference: the counter
must lie between the number of DONE entries and the number of all entries. With the processor
stopped and every entry DONE, the comparison is exact.

The scorer counts an anomaly only after MongoDB holds it, so an anomaly counter read before
MongoDB is never above the number of records, and one read after it is never below it unless a
scorer batch sat between the two writes at that moment. A counter below the records is therefore
reported as drift with "(or a scorer batch was in flight; check again)"; a second check tells the
two apart. With the scorer stopped, the comparison is exact.

**Rebuild.** It computes the state from MongoDB, then one Lua script does everything at once:

1. It changes nothing if `state:version`, `total_events` or the dashboard `anomaly_count`
   moved since the rebuild started.
2. It writes the keys of version `n+1`. `last_update` is copied from the old version when it
   exists. `status` is left out: the machine is `offline` until the next applied reading. The
   anomaly counters are written only when they are above 0. The `applied:anomaly:*` markers
   stay: every anomaly they cover is a stored record, so it is in the new counts.
3. It deletes the markers of events that are not DONE, so their retry counts them exactly once.
4. It sets `state:version` to `n+1` and gives the old version's keys a 60 s TTL.

Nothing is published on `live:events`. A subscriber sees the new total with the next delta, or
by reading the keys.

**The processor and the scorer must be stopped.** The rebuild refuses to run while a client named
`iip-processor` or `iip-scorer` is connected to the same Redis database, checking at the start
and again just before the switch. Two cases get past that check: an idle processor whose Redis connection was
dropped, and one that starts in the last moment before the switch. The script still refuses if
either has applied a new event by then. If the rebuild reports an unknown outcome (a timeout
during the switch), run the check; rebuilding again is safe.

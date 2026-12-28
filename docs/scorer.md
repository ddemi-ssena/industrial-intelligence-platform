# Online scorer

`iip-scorer` (`services/scorer`, feature 19) scores every processed reading with the champion
anomaly model and records each flagged reading as an anomaly.

```text
sensor.processed --> features (iip_core.features) --> champion model --> anomaly?
                                                                           |
                      MongoDB machine_events  <--  1. insert-if-absent  <--+
                      Kafka sensor.anomalies  <--  2. publish, delivery confirmed
                      Redis counters, live    <--  3. count once, publish on live:events
                      offsets                 <--  4. commit
```

## Run it

```bash
docker compose --profile core up -d     # Kafka, MongoDB, Redis
docker compose --profile ml up -d       # MLflow, for the model at startup
uv run --env-file .env iip-processor    # in another terminal: fills sensor.processed
uv run --env-file .env iip-scorer       # Ctrl+C stops cleanly
```

Or run everything in containers: `docker compose --profile app up -d`
([docker-compose.md](concepts/docker-compose.md)).

It needs `MLFLOW_TRACKING_URI`, the `MONGO_*` settings and `REDIS_PORT` from `.env`. The champion
must exist: train it with `scripts/train_anomaly_models.py` ([mlflow.md](mlflow.md)). Running the
core and `ml` profiles together is the streaming scenario plus MLflow; its memory is recorded in
[resources.md](reports/resources.md).

| Exit code | Meaning |
|---|---|
| 0 | Stopped cleanly |
| 1 | Startup error (a topic, MongoDB, Redis, MLflow or the champion is missing) or a fatal error |
| 2 | Stopped before the last batch was confirmed; its offsets were not committed, so it is scored again. An anomaly already stored in MongoDB may stay unpublished on `sensor.anomalies` (see below) |

A stats line every 10 s counts `consumed`, `scored`, `transition`, `missing`, `invalid`, `stale`,
`anomalies`, `stored` (new MongoDB records), `counted` (new Redis counts) and `retries`.
With `IIP_LOG_FORMAT=json` they are fields ([observability.md](observability.md)); measured rates are
in [reports/throughput.md](reports/throughput.md).

## Model

At startup the scorer resolves `iip_anomaly_detector@champion` to a version once and loads
exactly that version (`models:/iip_anomaly_detector/<version>`). Moving the alias takes effect
on the next start. MLflow is needed only at startup.

Each reading's features come from `iip_core.features`, the same code that training used
(ADR-0001). The scorer passes all 58 feature columns; the model selects its inputs and ignores
the rest ([mlflow.md](mlflow.md#model-contract-feature-19-depends-on-it)). Only a reading with
`status == "scored"` and `is_anomaly` becomes an anomaly. `transition` readings (the compressor
state has held for less than 300 s) and `missing` readings are counted, never written.

## Consumer group and order

The consumer group is `iip-scorer`; a new group starts at the earliest retained message.
Processed messages are keyed by `machine_id`, so one machine's readings arrive in order. Each
machine has its own feature history:

- **Invalid message.** A value that does not decode as a processed event is logged with its
  partition and offset, counted as `invalid`, skipped and committed. The processor validated
  it already, so this means a bug, not bad data.
- **Stale reading.** A reading that is not later than the machine's previous one (a redelivery,
  or a replay of an earlier period) is counted as `stale` and skipped.
- **Restart.** The feature history lives in memory. After a restart each machine starts afresh,
  so its readings are `transition` until `COMP` has held for 300 s of event time. An anomaly in
  that stretch is missed unless it was written before the restart. A gap of more than 60 s in
  the readings resets the history the same way, in training too.

## Writes and idempotency

Per batch, features and scores are computed once; only the writes are retried, with backoff,
after a transient failure. A fatal failure stops the scorer without committing.

1. **MongoDB first** (the source of truth): `insert_many(ordered=False)` into `machine_events`.
   The `_id` is `anomaly:<event_id>`, so a repeated insert is a duplicate key and counts as
   success. One reading has at most one anomaly: after a champion change, existing records
   keep the `model_version` that first flagged them. Record shape:
   [mongodb.md](mongodb.md#machine_events-regular-collection).
2. **Kafka:** one `sensor.anomalies` message per anomaly, keyed by `machine_id`, and the scorer
   waits for every delivery report. A retry or a rescored batch can publish the same
   `anomaly_id` again, so consumers deduplicate on it. Delivery is at least once only for
   anomalies the next run flags again; see the gap below. Message shape:
   [event-schema.md](event-schema.md#anomaly-message).
3. **Redis:** one Lua script per anomaly sets `applied:anomaly:<event_id>` (24 h TTL) and, only
   if the marker is new, increments the machine and dashboard `anomaly_count` and publishes the
   anomaly on `live:events`, which the API relays as an SSE `anomaly` event
   ([redis.md](redis.md#anomaly-counters)). A retry or a redelivery publishes nothing again.
4. **Offsets** are committed last.

A crash at any point repeats these steps harmlessly, apart from two cases the drift check finds
and the rebuild repairs ([redis.md](redis.md#drift-check-and-rebuild)): a record stored before a
crash whose reading is rescored as `transition` after the restart is never counted, and an
anomaly retried after its marker expired is counted twice.

One gap has no repair: if the scorer stops after MongoDB stored a batch's records but before
Kafka confirmed them (exit 2, or a crash), the restart rescores the batch with a fresh feature
state. Readings in the first 300 s of event time are then `transition` and are not flagged, so
their records stay in `machine_events` but are never published on `sensor.anomalies`. The topic
is a notification feed, not a complete history: read `machine_events` for every anomaly.

## Tests

- `uv run poe test` runs the loop against fakes and the adapters without servers.
- `uv run --env-file .env pytest services/scorer` adds the MongoDB store and Redis counter tests
  (a throwaway `iip_test_*` database and Redis database 15; skipped without `.env`).

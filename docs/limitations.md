# Known limitations

What this project does not do, what was not measured, and how far its results can be trusted.

## The data

- **One machine.** MetroPT-3 records a single air compressor on one metro train. Nothing here shows
  that a threshold or a model works on another machine.
- **A replay, not a live feed.** The readings are from February to September 2020. "Live" in the
  dashboard means that a reading has just been replayed, not that a train is sending it.
- **Four documented failures**, all air leaks. That is enough to compare detectors roughly, and too
  few to train a supervised classifier or to test significance
  ([EDA report](reports/eda-report.md#label-limits)).
- **Approximate labels.** The failure times are rounded to whole or half hours. Row 2 of the source
  table also names a maintenance date before its failure. The values are kept as published.
- **No stated timezone.** Timestamps are read as UTC. The data cannot confirm it
  ([ADR-0004](adr/0004-event-identity.md)).
- **Gaps.** Ten gaps last between 20 and 48 hours. They are shown as gaps, never filled.

## The models

- **An anomaly is not a failure prediction.** It says that a reading looks unusual compared with the
  training period. In three of the four 7-day run-ups, the champion flagged readings *less* often
  than in normal operation ([evaluation, "Failure periods"](reports/model-evaluation.md#failure-periods)).
  The project supports maintenance decisions; it does not forecast a breakdown.
- **The champion was chosen on the failure windows it is judged by**, so detecting 4 of 4 windows is
  not an independent result ([anomaly models](reports/anomaly-models.md)).
- **It flags part of a failure, not all of it:** between 3 % and 24 % of the scored readings inside a
  window.
- **Look-alikes are not labelled.** Other periods show the same pattern as the documented failures,
  so some counted false positives may be real events.
- **Switching moments are never scored.** A reading is scored only after the compressor has held its
  state for 300 s. After a restart of the scorer, or a gap of more than 60 s, that wait starts again
  ([scorer](scorer.md#consumer-group-and-order)).
- **No drift monitoring and no scheduled retraining.** Training is a manual command.

## Operation

- **Local and single-user.** One Kafka broker, one MongoDB, one Redis, no replication and no backups.
  The data lives in Docker volumes on one computer.
- **No authentication on the API, the dashboard, Kafka, Redis or MLflow**, and no encryption between
  the services. Every port is published on `127.0.0.1` only. Do not expose it to a network as it is.
- **No health level.** The dashboard shows separate facts (heartbeat, anomaly count, failure windows,
  data gaps). It never combines them into "healthy" or "failing", because no rule for that is defined.
- **Analytics are not live.** The analytics charts change only when the `iip_elt` DAG runs. Each run
  copies everything again instead of only the new readings.
- **Consistency checks run by hand.** `iip-reconcile` and `iip-live-state` report problems with exit
  codes; nothing schedules them or sends alerts.
- **Redis is needed for live values.** When it is down, the live endpoints answer 503 and the
  processor waits. [ADR-0003](adr/0003-redis-derived-state.md) planned a fallback to MongoDB for the
  API, which was not built.
- **`sensor.anomalies` can miss an anomaly** when the scorer stops at the wrong moment. MongoDB still
  has it ([scorer](scorer.md#writes-and-idempotency)).

## Not measured or not tested

- **Peak memory** with a replay and an ELT run at the same time. The estimate is about 4.6 GiB
  ([resources](reports/resources.md)).
- **A full backfill** of 1.5 million readings. About 25 minutes is a calculation from shorter runs
  ([throughput](reports/throughput.md)).
- **The scorer in CI.** The end-to-end test leaves it out, because it needs a trained model. Its
  parts have their own tests.
- **The dashboard in a real browser.** Component tests run in jsdom; there are no browser tests.

## Known defects

- **A hand-written message on `sensor.dlq` can stop the processor.** A record with a NUL character
  in a key, or a number larger than 64 bits, fails to store, and the processor stops on it again
  after every restart. The producer and the processor never write such records themselves.
- **Stopping the processor can take about 30 seconds while Kafka is down.** It finishes waiting for
  its deliveries first. During a long Kafka outage it can also queue the same output several times;
  consumers remove the repeats by `event_id`.
- **`iip-reconcile` is slow on large data.** It took about 13 seconds for 71,000 readings. A full
  dataset would take an estimated 4 to 5 minutes and more memory.
- **A label overlaps in the "Anomalies per day" chart.** The word "anomalies" covers the top value of
  the axis. The table below the chart shows the same numbers.

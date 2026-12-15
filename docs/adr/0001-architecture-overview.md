# ADR-0001: Architecture overview

- **Status:** Accepted
- **Date:** 2026-12-15

## Context

We need an end-to-end platform that replays the MetroPT-3 sensor dataset as a live stream. The platform must:

- monitor equipment health in real time;
- detect anomalies;
- run analytical (ELT) pipelines;
- expose everything through an API and a dashboard.

The technology stack is fixed by the assignment: Python, Kafka, MongoDB, Redis, Airflow, dbt + DuckDB, scikit-learn + MLflow, FastAPI, React, Docker Compose. The development machine has 16 GB RAM (Windows + WSL2).

## Decision

```
pinned dataset ────► producer ─► Kafka sensor.raw ─► processor ─┬─► MongoDB (history, source of truth)
                                                                ├─► Redis (derived live state + pub/sub)
                                                                ├─► Kafka sensor.dlq (rejected events)
                                                                └─► Kafka sensor.processed ─► scorer ─► sensor.anomalies,
                                                                                                         machine_events, Redis
Airflow: Mongo ─► Parquet (raw layer) ─► DuckDB ─► dbt (staging/intermediate/marts) ─► Parquet exports
ML: features (shared code) ─► baseline + Isolation Forest ─► MLflow tracking + registry (@champion)
FastAPI: Mongo + Redis + mart exports + MLflow ─► REST + SSE ─► React dashboard
```

Key structural rules:

1. **One write path.** All readings, including the historical backfill, enter through Kafka and the processor, so validation, deduplication and DLQ logic exist exactly once.
2. **Business logic lives in `iip_core` and does no I/O.** Services are thin adapters around it, which keeps the logic unit-testable without Docker.
3. **MongoDB is the source of truth. Redis is derived and rebuildable** (ADR-0003).
4. **Idempotent processing** (ADR-0002), with deterministic event identity (ADR-0004).
5. **DuckDB has a single writer** (dbt). The API reads Parquet exports of the marts, never the writer's database file.
6. **Online inference is a separate scorer service.** It uses the same feature code as training, to avoid training/serving skew.
7. **Compose profiles** (`core`, `pipeline`, `ml`) and per-service memory limits keep the stack runnable on 16 GB.

## Consequences

- More moving parts than a monolith, but each is independently understandable and testable.
- Correctness hinges on idempotency. That is deliberate: it is the main engineering focus, and it is covered by crash-injection tests (M2).
- Running everything at once is close to the memory budget. Development uses one profile at a time.

## Plain-language summary

Sensor readings travel like parcels:

- The producer posts them into Kafka, a durable mailroom that remembers everything.
- The processor checks each parcel, records it in MongoDB (the permanent logbook) and updates Redis (the fast whiteboard showing current status).
- Every night-style batch, Airflow copies the logbook into an analytics warehouse, where dbt builds clean, tested tables.
- A machine-learning model learns what "normal" looks like and flags unusual readings.
- The API and dashboard show all of this live.

## How to explain this in an interview

> "I separated the streaming path, the analytical path and the ML path, and made every write path idempotent.
> MongoDB is the source of truth; Redis is a rebuildable cache of current state; Kafka decouples ingestion from processing and lets me replay history.
> Business logic is pure Python with no I/O, so it's unit-tested without infrastructure. Services are thin adapters around it."

# Documentation

| I want to... | Read |
|---|---|
| see what the project is and start it | [Project README](../README.md) |
| show it to someone in five minutes | [Demo](demo.md) |
| understand the technologies | [Concepts](concepts/README.md) |
| know why it is built this way | [Architecture decisions](#architecture-decisions) |
| know what it does not do | [Known limitations](limitations.md) |
| see the results and measurements | [Reports](reports/README.md) |

## Architecture decisions

| Decision | In short |
|---|---|
| [ADR-0001: Architecture overview](adr/0001-architecture-overview.md) | The parts, and one write path for all readings |
| [ADR-0002: Idempotent persistence](adr/0002-idempotent-timeseries-persistence.md) | How a reading counts once although it can arrive twice |
| [ADR-0003: Redis as derived state](adr/0003-redis-derived-state.md) | Why Redis can always be rebuilt from MongoDB |
| [ADR-0004: Event identity](adr/0004-event-identity.md) | How every reading gets a permanent id |

## Reference

| Area | Document |
|---|---|
| Messages, validation rules and Kafka topics | [Event schema](event-schema.md) |
| Collections, indexes, reconciliation, failure records | [MongoDB](mongodb.md) |
| Live state, live channel, drift check and rebuild | [Redis](redis.md) |
| The Airflow DAG, raw layer, dbt models and data tests | [ELT pipeline](pipeline.md) |
| Model inputs | [Features](features.md) |
| Training, registry and the champion | [MLflow](mlflow.md) |
| Online anomaly detection | [Scorer](scorer.md) |
| Endpoints, parameters, errors and the live stream | [API](api.md) |
| Pages and what they read | [Dashboard](../frontend/README.md) |
| Containers, profiles, health checks | [Docker Compose](concepts/docker-compose.md) |
| Logs, counters, consumer lag | [Observability](observability.md) |
| Local data files | [data/](../data/README.md) |

Commands for contributors and AI coding tools are in [AGENTS.md](../AGENTS.md).

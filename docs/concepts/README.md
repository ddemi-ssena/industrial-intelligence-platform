# Concepts

Short, plain-language explanations of the ideas used in this project, so you can understand, and explain, why the system is built this way.

| Page | What it covers |
|---|---|
| [Why each technology](stack.md) | The role of each tool, and what would go wrong without it |
| [The concepts behind the platform](concepts.md) | Kafka, idempotency, leases, time series, Lua scripts, event time, SSE, ELT, DuckDB, dbt, Airflow, features and leakage, the detectors, MLflow |
| [Docker Compose](docker-compose.md) | Profiles, health checks, memory limits, the application containers |
| [Reading the sensor figures](reading-sensor-figures.md) | What each sensor shows, and one failure explained step by step |

Architecture decisions are recorded separately in [`../adr/`](../adr/).

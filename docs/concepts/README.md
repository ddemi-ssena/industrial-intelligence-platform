# Concepts

Short, plain-language explanations of each concept used in this project. They're written as each concept is introduced during implementation, so you can understand, and explain, why the system is built this way.

| Page | Introduced in | Status |
|---|---|---|
| [Why each technology](stack.md) | M0 | written |
| [Docker Compose: profiles, healthchecks, memory limits](docker-compose.md) | M0 | written |
| [Reading the sensor figures](reading-sensor-figures.md) | M1 | written |
| Kafka: topics, partitions, consumer groups, offsets, rebalances, DLQ | M2 | planned |
| Delivery guarantees and idempotency | M2 | planned |
| Leases and fencing tokens | M2 | planned |
| MongoDB time series collections, buckets, indexes | M2 | planned |
| Redis atomicity and Lua scripts | M2 | planned |
| Event time vs processing time | M2 | planned |
| SSE vs WebSocket | M2 | planned |
| ELT vs ETL, data lake layers, Parquet | M3 | planned |
| DuckDB's single-writer model | M3 | planned |
| dbt models and tests | M3 | planned |
| Airflow DAGs, tasks, retries, pools | M3 | planned |
| Feature engineering and temporal leakage | M4 | planned |
| Isolation Forest and baseline detectors | M4 | planned |
| MLflow tracking and model registry | M4 | planned |

Architecture decisions are recorded separately in [`../adr/`](../adr/).

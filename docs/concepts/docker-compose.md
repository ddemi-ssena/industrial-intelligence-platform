# Docker Compose: profiles, healthchecks, memory limits

**Compose** describes a multi-container system in one file (`docker-compose.yml`). `docker compose up` starts all the containers on a private network, where they reach each other by service name (e.g. `kafka:9092`).

## Profiles
A profile is a label on a service. Services with a profile start only when that profile is requested:

```bash
docker compose --profile core up -d                  # Kafka, MongoDB, Redis
docker compose --profile core --profile pipeline up -d   # + Airflow (M3)
```

**Why:** on a 16 GB laptop, running everything at once is close to the limit. Profiles let you run only what the current task needs.

## Healthchecks
A container can be *running* while the program inside isn't *ready*. MongoDB, for example, may still be initializing. A healthcheck is a command Docker runs periodically; the container is `healthy` only when it succeeds.

Later, services declare `depends_on: {mongo: {condition: service_healthy}}`, so they start only once their dependencies are actually ready.

| Service | Healthcheck |
|---|---|
| Kafka | `kafka-broker-api-versions.sh` asks the broker which APIs it supports. Its CLI runs with a 64 MB heap so the check stays cheap. |
| MongoDB | `mongosh` sends `ping` |
| Redis | `redis-cli ping` |

## Memory limits
`mem_limit` caps a container's RAM. If a service exceeds it, *only that container* is killed (OOM). Without limits, one runaway service could exhaust the WSL VM and freeze the whole laptop.

Two settings matter beyond `mem_limit`:

- **MongoDB:** by default its WiredTiger cache takes about 50% of (RAM − 1 GB). We cap it with `--wiredTigerCacheSizeGB 0.5`.
- **Kafka:** a Java program; we fix its heap with `-Xmx512m -Xms512m`.

## Two Kafka listeners — why?
Kafka tells clients which address to connect back to (the *advertised listener*). Containers must use `kafka:9092`, but programs on your Windows host must use `localhost:9094`. So there are two listeners, each advertising the right address for its audience.

## Ports bound to 127.0.0.1
`127.0.0.1:27017:27017` exposes MongoDB only to your own machine, not to your Wi-Fi network.

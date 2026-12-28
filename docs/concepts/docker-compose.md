# Docker Compose: profiles, healthchecks, memory limits

**Compose** describes a multi-container system in one file (`docker-compose.yml`). `docker compose up` starts all the containers on a private network, where they reach each other by service name (e.g. `kafka:9092`).

## Profiles
A profile is a label on a service. Services with a profile start only when that profile is requested:

```bash
docker compose --profile core up -d                  # Kafka, MongoDB, Redis
docker compose --profile pipeline up -d              # MongoDB, Postgres, Airflow
docker compose --profile ml up -d                    # MLflow and its Postgres
docker compose --profile app up -d                   # the whole live stack in containers
```

**Why:** on a 16 GB laptop, running everything at once is close to the limit. Profiles let you run only what the current task needs.

## Healthchecks
A container can be *running* while the program inside isn't *ready*. MongoDB, for example, may still be initializing. A healthcheck is a command Docker runs periodically; the container is `healthy` only when it succeeds.

Services declare `depends_on: {mongo: {condition: service_healthy}}`, so they start only once their dependencies are actually ready.

| Service | Healthcheck |
|---|---|
| Kafka | `kafka-broker-api-versions.sh` asks the broker which APIs it supports. Its CLI runs with a 64 MB heap so the check stays cheap. |
| MongoDB | `mongosh` sends `ping` through the container's network address. On a new volume the image first runs a setup-only server on `127.0.0.1`, which must not count as ready. |
| Redis | `redis-cli ping` |
| API | `GET /api/health`, which is 503 while MongoDB or Redis is down |
| Dashboard | nginx answers `/` |
| Processor, scorer | their heartbeat file is younger than 60 s (below) |

The processor and the scorer serve no port to ask. Their loop touches the file named by `IIP_HEARTBEAT_FILE` at every poll, about once a second. A loop that hangs, or that keeps retrying MongoDB or Redis, stops touching it and turns `unhealthy`. While only Kafka is down they keep polling and stay `healthy`; Kafka's own healthcheck shows that failure.

Docker does not restart an `unhealthy` container. It only restarts one that *exits* (`restart: unless-stopped`).

## The application containers
The `app` profile adds the processor, the scorer, the API and the dashboard to the infrastructure they need. It includes that infrastructure (the `core` and `ml` services), so one flag is enough:

```bash
docker compose --profile app up -d      # the first start builds the images
docker compose --profile app ps
docker compose run --rm producer --speed 60 --limit 1000
```

- The dashboard is on http://127.0.0.1:8090 and the API on http://127.0.0.1:8100 (`FRONTEND_PORT` and `API_PORT` in `.env`). nginx serves the dashboard and passes `/api` on to the API.
- After a code change, rebuild: `docker compose --profile app up -d --build`.
- **The producer runs on demand.** It has a profile of its own (`replay`), so `up` never starts it. Give it the same options as `uv run iip-producer`. It needs the dataset in `data/raw/`. Readings that are already stored are recognised and skipped, so replaying them does not move the dashboard; continue after the last stored reading with `--start "YYYY-MM-DD HH:MM:SS"`.
- **Run each service here or on the host, not both.** Two processors would share the messages, and a host-run API holds port 8100.
- **No trained model yet:** the scorer exits with a hint and Docker keeps retrying, so `ps` shows it restarting. It starts by itself after the first training ([mlflow.md](../mlflow.md)). The rest of the stack works without it.
- **No ELT run yet:** the analytics endpoints answer 503 until the marts exist ([pipeline.md](../pipeline.md)). The API reads `warehouse/marts` through a read-only mount.
- **Inside the containers** MongoDB is `mongo:27017` and Redis is `redis:6379`. `MONGO_PORT` and `REDIS_PORT` in `.env` only change the ports on your machine.
- The maintenance commands (`iip-reconcile`, `iip-live-state`, `iip-load-events`) still run on the host. Before `iip-live-state --rebuild`, stop the writers: `docker compose stop processor scorer`.

The four Python images come from one `infra/compose/python/Dockerfile`. Each holds only its own service and dependencies, at the versions in `uv.lock`, and runs as a non-root user. `.dockerignore` lets only the workspace into the build, so `.env` and the data never reach an image.

## Logs
`docker compose logs -f processor scorer` follows the services. The Python services write one JSON object per line there ([observability.md](../observability.md)). Docker keeps every line by default; here each container keeps at most three files of 10 MB.

## Memory limits
`mem_limit` caps a container's RAM. If a service exceeds it, *only that container* is killed (OOM). Without limits, one runaway service could exhaust the WSL VM and freeze the whole laptop.

Two settings matter beyond `mem_limit`:

- **MongoDB:** by default its WiredTiger cache takes about 50% of (RAM − 1 GB). We cap it with `--wiredTigerCacheSizeGB 0.5`.
- **Kafka:** a Java program; we fix its heap with `-Xmx512m -Xms512m`.

## Two Kafka listeners — why?
Kafka tells clients which address to connect back to (the *advertised listener*). Containers must use `kafka:9092`, but programs on your Windows host must use `localhost:9094`. So there are two listeners, each advertising the right address for its audience.

## Ports bound to 127.0.0.1
`127.0.0.1:27017:27017` exposes MongoDB only to your own machine, not to your Wi-Fi network.

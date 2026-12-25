# MLflow: tracking server and model registry

The `ml` compose profile runs an MLflow 3.19.0 tracking server with its model registry. Training
on the host logs runs and registers models there, and services read models back from the same
place. The online scorer (feature 19) will load the `@champion` model from it.

| What | Where |
|---|---|
| Tracking server, registry and UI | `mlflow` service, `http://127.0.0.1:${MLFLOW_PORT}` from the host (default port 5000), `http://mlflow:5000` from containers on the compose network |
| Runs, metrics, params and the registry | `mlflow-postgres` service: Postgres 18, database and user `mlflow`, volume `mlflow-postgres-data`, no published port |
| Artifacts (model files, logged files) | served by the `mlflow` server itself (`mlflow-artifacts:/` URIs), stored in volume `mlflow-artifacts` at `/mlartifacts` |
| Python client | `mlflow-skinny==3.19.0` in the `ml` workspace member, the same version as the server |

The server serves the artifacts itself, so clients never need direct access to the artifact
volume. Host training and containers both read and write model files over HTTP.

## Running it

1. Add the MLflow variables from `.env.example` to `.env`: `MLFLOW_DB_PASSWORD`, `MLFLOW_PORT` and
   `MLFLOW_TRACKING_URI`. The password goes into the backend store URL, so use letters, digits,
   `-` and `_` only.
   - Compose checks the whole file, so **every** `docker compose` command, `--profile core` and
     `--profile pipeline` included, stops with "set MLFLOW_DB_PASSWORD in .env" until it is
     set.
   - Postgres takes `MLFLOW_DB_PASSWORD` the first time it starts. Changing it later means
     recreating the `mlflow-postgres-data` volume, which discards every run and registered model
     (see [Wiping it](#wiping-it)).
2. Check that the port is free (`netstat -ano | findstr :5000` on Windows). If it is taken, set
   another `MLFLOW_PORT` and the matching `MLFLOW_TRACKING_URI`.
3. Start the profile. The resource budget (docs/reports/resources.md, scenario C) assumes Kafka,
   Redis and Airflow are stopped; MongoDB may keep running.

   ```bash
   docker compose --profile ml up -d
   docker compose --profile ml ps        # mlflow and mlflow-postgres "healthy"
   ```

   The first run builds the `iip-mlflow:3.19.0` image from `infra/compose/mlflow/`, which is
   the official `ghcr.io/mlflow/mlflow:v3.19.0` image plus the `psycopg2` Postgres driver. If
   compose's builder asks for extra privileges, build it directly with
   `docker build -t iip-mlflow:3.19.0 infra/compose/mlflow`.
4. Open http://127.0.0.1:5000. Use `127.0.0.1`, not `localhost`: see
   [Server settings](#server-settings).
5. Stop it with `docker compose --profile ml down`. Runs, models and artifacts stay in the two
   volumes and are there again at the next `up -d`.

Host tools find the server through `MLFLOW_TRACKING_URI`, so run them with the env file:

```bash
uv run --env-file .env python <training script>
```

## Live test

```bash
uv run --env-file .env pytest ml/tests/test_mlflow_live.py
```

It needs the profile up. It creates an experiment and a registered model, both named
`iip_test_<16 hex>`, and in them:

1. logs a run with a param, a metric and a text artifact;
2. logs a throwaway pyfunc model and registers it;
3. sets the alias `smoke` on version 1;
4. loads `models:/iip_test_<hex>@smoke` and checks its prediction;
5. downloads the text artifact and checks its content.

Afterwards it deletes the registered model and the experiment, also when an assertion fails.
MLflow only soft-deletes experiments, so deleted `iip_test_*` experiments stay in the backend
store, hidden from the UI and from searches of active experiments. The `iip_test_` prefix is
reserved for these throwaway objects. Without `MLFLOW_TRACKING_URI` the test is skipped, as it
is in `uv run poe check`.

## Server settings

These are set in `docker-compose.yml` and differ from MLflow's defaults:

- **Backend store URI** in `MLFLOW_BACKEND_STORE_URI`, as `postgresql+psycopg2://...`. It holds
  the password, so it is passed in the environment and never on the command line. The driver
  is named explicitly because SQLAlchemy 2.1 in the image maps a bare `postgresql://` to
  psycopg 3, which the image does not have.
- **`--workers=2`** instead of 4. With the default four workers and the job runner, the server
  needs about 1.7 GiB. One local user needs two.
- **`MLFLOW_SERVER_ENABLE_JOB_EXECUTION=false`.** The job runner serves MLflow's GenAI
  evaluation and prompt optimisation jobs, which this project does not use. It starts four
  extra processes of about 220 MB each.
- **`MLFLOW_SERVER_ALLOWED_HOSTS=127.0.0.1:${MLFLOW_PORT},mlflow:5000`.** MLflow checks the
  `Host` header against DNS rebinding. Its defaults reject the compose name `mlflow:5000`, so the
  list names exactly the two documented addresses, with no wildcard. A request to
  `localhost:<port>` gets `403 Invalid Host header`. `/health` is not checked.
- **No authentication.** The usage model is local and trusted, and the port binds to
  `127.0.0.1` only (project overview, Usage model).

Memory: about 636 MiB idle and 651 MiB at the peak of the live test (mlflow), plus about 86 MiB
(mlflow-postgres). The limits are 1 GiB and 256 MiB (docs/reports/resources.md, scenario C).

## Wiping it

To discard every run, registered model and artifact:

```bash
docker compose --profile ml down
docker volume rm iip_mlflow-postgres-data iip_mlflow-artifacts
docker compose --profile ml up -d
```

There is no backup, retention or garbage collection. Deleted runs and experiments stay in
Postgres, and their artifacts stay in the volume, until the volumes are removed.

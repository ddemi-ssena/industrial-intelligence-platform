# MLflow tracking server for the `ml` profile (docs/mlflow.md).
# The official image has no Postgres driver; the backend store needs one. Keep the tag equal to
# the `mlflow-skinny` pin in ml/pyproject.toml.
FROM ghcr.io/mlflow/mlflow:v3.19.0

RUN pip install --no-cache-dir "psycopg2-binary==2.9.13"

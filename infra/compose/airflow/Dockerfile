# Airflow for the `pipeline` profile (docs/pipeline.md).
# The base image already ships pyarrow 25.0.1; only the MongoDB driver is added, pinned by
# Airflow's own constraints file so it cannot upset Airflow's dependencies.
FROM apache/airflow:3.4.1-python3.12

ARG AIRFLOW_VERSION=3.4.1
RUN pip install --no-cache-dir "pymongo==4.20.2" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt"

# dbt for the `dbt_build` task, in a virtualenv of its own so its pins never meet Airflow's.
# Same versions as uv.lock (a pytest keeps them equal); the task runs /opt/dbt-venv/bin/dbt.
USER root
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir \
        "dbt-core==1.12.8" "dbt-duckdb==1.12.0" "duckdb==2.0.1"
USER airflow
ENV DBT_SEND_ANONYMOUS_USAGE_STATS=false

COPY --chmod=0755 iip-entrypoint.sh /iip-entrypoint.sh
ENTRYPOINT ["/usr/bin/dumb-init", "--", "/iip-entrypoint.sh"]

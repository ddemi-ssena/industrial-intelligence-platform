"""`iip_elt`: the full ELT chain, from a MongoDB snapshot to the tested mart exports.

1. `extract_sensor_readings` and `extract_machine_events` replace the raw Parquet snapshot.
2. `write_manifest` records the run that produced it (only after both extracts succeeded).
3. `dbt_build` runs `dbt build`: models, data quality tests and the mart Parquet exports.
4. `quality_gate` passes the run only for a clean build of a non-empty snapshot.

Transient failures (MongoDB unreachable, dbt crashing, timeouts) are retried; a data quality
failure is not: `dbt_build` returns it as a result and `quality_gate` (no retries) fails the run.
All logic lives in `iip_pipeline` (services/pipeline, tested on the host); this file only wires
the tasks. See docs/pipeline.md for reruns and failure behaviour.
"""

import os
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.sdk import dag, task

READINGS = "sensor_readings"
EVENTS = "machine_events"


@dag(
    dag_id="iip_elt",
    schedule="@daily",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,  # snapshots and dbt builds never overlap
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["iip", "elt"],
    doc_md=__doc__,
)
def iip_elt() -> None:
    @task(execution_timeout=timedelta(minutes=30))
    def extract_sensor_readings() -> int:
        from iip_pipeline.extract import extract_from_env

        return extract_from_env(READINGS, os.environ)

    @task(execution_timeout=timedelta(minutes=30))
    def extract_machine_events() -> int:
        from iip_pipeline.extract import extract_from_env

        return extract_from_env(EVENTS, os.environ)

    @task
    def write_manifest(readings: int, events: int) -> str:
        from iip_pipeline.extract import manifest_from_env

        path = manifest_from_env(
            {READINGS: readings, EVENTS: events}, os.environ, datetime.now(UTC)
        )
        return path.as_posix()

    @task(execution_timeout=timedelta(minutes=20))
    def dbt_build() -> dict[str, Any]:
        from iip_pipeline.elt import run_dbt_build

        return dict(run_dbt_build(os.environ))

    @task(retries=0)
    def quality_gate(summary: dict[str, Any], readings: int) -> str:
        from iip_pipeline.elt import DbtSummary, quality_gate

        return quality_gate(DbtSummary(**summary), readings)

    readings = extract_sensor_readings()
    manifest = write_manifest(readings, extract_machine_events())
    summary = dbt_build()
    manifest >> summary
    quality_gate(summary, readings)


iip_elt()

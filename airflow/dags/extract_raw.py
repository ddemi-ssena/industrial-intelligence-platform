"""`iip_extract_raw`: full-snapshot extract of MongoDB into the raw Parquet layer.

Two extract tasks replace `warehouse/raw/sensor_readings.parquet` and
`warehouse/raw/machine_events.parquet`; the manifest task runs only when both succeeded and
records which run produced them (docs/pipeline.md). All logic lives in `iip_pipeline`
(services/pipeline, tested on the host); this file only wires the tasks. Retries, the dbt
chain and the quality gate arrive with feature 14.
"""

import os
from datetime import UTC, datetime

from airflow.sdk import dag, task

READINGS = "sensor_readings"
EVENTS = "machine_events"


@dag(
    dag_id="iip_extract_raw",
    schedule="@daily",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,  # snapshots never overlap
    default_args={"retries": 0},
    tags=["iip", "elt"],
    doc_md=__doc__,
)
def iip_extract_raw() -> None:
    @task
    def extract_sensor_readings() -> int:
        from iip_pipeline.extract import extract_from_env

        return extract_from_env(READINGS, os.environ)

    @task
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

    write_manifest(extract_sensor_readings(), extract_machine_events())


iip_extract_raw()

"""Live extract against a real MongoDB.

Skipped unless MongoDB credentials are in the environment; run with
`uv run --env-file .env pytest services/pipeline` while MongoDB is up (core or pipeline
profile). Each test gets an `iip_test_<hex>` database, created with the same `sensor_readings`
time series options as `mongo-init`, and dropped afterwards. The real database is never touched.
"""

import json
import os
import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from iip_pipeline import extract as ex
from iip_pipeline.settings import make_mongo, settings_from_env
from pymongo.database import Database

pytestmark = pytest.mark.skipif(
    not os.environ.get("MONGO_ROOT_PASSWORD"),
    reason="MongoDB credentials not set; run with `uv run --env-file .env pytest`",
)

Doc = dict[str, Any]
TIMESERIES = {"timeField": "timestamp", "metaField": "meta", "granularity": "seconds"}


@pytest.fixture
def db() -> Iterator[Database[Doc]]:
    settings = settings_from_env(os.environ)
    client = make_mongo(settings)
    name = f"iip_test_{uuid.uuid4().hex[:12]}"
    assert name != settings.mongo_database
    try:
        client[name].create_collection(ex.READINGS, timeseries=TIMESERIES)
        client[name].create_collection(ex.EVENTS)
        yield client[name]
    finally:
        client.drop_database(name)
        client.close()


def test_a_snapshot_keeps_every_physical_copy(
    db: Database[Doc],
    tmp_path: Path,
    reading: Callable[..., Doc],
    failure: Callable[..., Doc],
    anomaly: Callable[..., Doc],
) -> None:
    docs = [reading(second=s) for s in (0, 10, 20)]
    copy = {**docs[1], "token": 2}
    del copy["_id"]
    db[ex.READINGS].insert_many([*docs, copy])
    db[ex.EVENTS].insert_many([failure(row=1), failure(row=2), anomaly("2020-04-18 10:00:01")])

    assert ex.extract(db, ex.READINGS, tmp_path, batch_size=2) == 4
    assert ex.extract(db, ex.EVENTS, tmp_path) == 3

    readings = pq.read_table(tmp_path / "sensor_readings.parquet").to_pylist()
    assert sorted(r["event_id"] for r in readings) == sorted(
        [d["event_id"] for d in docs] + [docs[1]["event_id"]]
    )
    copies = [r for r in readings if r["event_id"] == docs[1]["event_id"]]
    assert sorted(r["token"] for r in copies) == [1, 2]
    assert len({r["_id"] for r in copies}) == 2
    assert {r["timestamp"] for r in readings} == {d["timestamp"] for d in docs}

    events = pq.read_table(tmp_path / "machine_events.parquet").to_pylist()
    assert sorted(e["_id"] for e in events) == sorted(
        [failure(row=1)["_id"], failure(row=2)["_id"], anomaly("2020-04-18 10:00:01")["_id"]]
    )
    [stored] = [e for e in events if e["event_type"] == "anomaly"]
    assert (stored["score"], stored["model_version"], stored["start"]) == (0.75, "1", None)


def test_a_rerun_replaces_the_snapshot(
    db: Database[Doc], tmp_path: Path, reading: Callable[..., Doc]
) -> None:
    db[ex.READINGS].insert_one(reading(second=0))
    assert ex.extract(db, ex.READINGS, tmp_path) == 1
    db[ex.READINGS].insert_one(reading(second=10))
    assert ex.extract(db, ex.READINGS, tmp_path) == 2
    assert pq.read_table(tmp_path / "sensor_readings.parquet").num_rows == 2


def test_an_empty_database_gives_empty_files(db: Database[Doc], tmp_path: Path) -> None:
    assert ex.extract(db, ex.READINGS, tmp_path) == 0
    assert ex.extract(db, ex.EVENTS, tmp_path) == 0
    assert pq.read_table(tmp_path / "machine_events.parquet").num_rows == 0


def test_the_airflow_task_entry_points_use_the_environment(
    db: Database[Doc], tmp_path: Path, reading: Callable[..., Doc], failure: Callable[..., Doc]
) -> None:
    db[ex.READINGS].insert_one(reading())
    db[ex.EVENTS].insert_one(failure())
    env = {**os.environ, "MONGO_DATABASE": db.name, "IIP_RAW_DIR": str(tmp_path / "raw")}
    counts = {name: ex.extract_from_env(name, env) for name in (ex.READINGS, ex.EVENTS)}
    assert counts == {ex.READINGS: 1, ex.EVENTS: 1}
    path = ex.manifest_from_env(counts, env, datetime(2026, 12, 22, tzinfo=UTC))
    body = json.loads(path.read_text("utf-8"))
    assert body["database"] == db.name and body["tables"] == counts
    assert sorted(p.name for p in (tmp_path / "raw").iterdir()) == [
        "_manifest.json",
        "machine_events.parquet",
        "sensor_readings.parquet",
    ]

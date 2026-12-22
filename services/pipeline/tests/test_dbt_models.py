"""The real dbt models (dbt/) built on small fixture Parquet files.

Each fixture writes raw files with the extract's own writer and schemas into `tmp_path`, runs
`dbt build` in a child process (DuckDB file, target and log paths all under `tmp_path`), then
reads the models back with `duckdb`. A child process, not `dbtRunner`, because dbt-duckdb keeps
its connection open in the process that ran it. No Docker, MongoDB or `warehouse/`
files are needed, and the real `warehouse/` is never touched.
"""

import json
import math
import os
import subprocess
import sys
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from bson import ObjectId
from iip_core import events as ev
from iip_core.processing import reading_document
from iip_pipeline import raw
from iip_pipeline.extract import write_parquet

Doc = dict[str, Any]
DBT_DIR = Path(__file__).parents[3] / "dbt"
ANALOG = [s.lower() for s in ev.ANALOG_SENSORS]
DIGITAL = [s.lower() for s in ev.DIGITAL_SENSORS]


def _reading(ts: str, tp2: float, comp: int, token: int = 1, oid: str | None = None) -> Doc:
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 2.25)
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1.0))
    values["TP2"], values["COMP"] = tp2, float(comp)
    doc = reading_document(ev.build_event(ts, values), token)
    return {"_id": ObjectId(oid) if oid else ObjectId(), **doc}


def _build(tmp_path: Path, readings: list[Doc], events: list[Doc]) -> duckdb.DuckDBPyConnection:
    raw_dir = tmp_path / "raw"
    write_parquet(
        readings, raw_dir / "sensor_readings.parquet", raw.reading_row, raw.READINGS_SCHEMA
    )
    write_parquet(events, raw_dir / "machine_events.parquet", raw.event_row, raw.EVENTS_SCHEMA)
    db_path = tmp_path / "iip.duckdb"
    dbt = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    result = subprocess.run(
        [
            str(dbt), "build",
            "--project-dir", str(DBT_DIR),
            "--profiles-dir", str(DBT_DIR),
            "--target-path", str(tmp_path / "target"),
            "--log-path", str(tmp_path / "logs"),
            "--vars", json.dumps({"raw_dir": raw_dir.as_posix()}),
        ],
        env={**os.environ, "IIP_DUCKDB_PATH": str(db_path)},
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )  # fmt: skip
    assert result.returncode == 0, result.stdout[-3000:]
    return duckdb.connect(str(db_path), read_only=True)


def _rows(con: duckdb.DuckDBPyConnection, sql: str) -> list[dict[str, Any]]:
    cursor = con.execute(sql)
    names = [d[0] for d in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


# Day 1: a reading stored three times (tokens 2, 1, 1), then two more; day 2: one reading.
A = "2020-02-01 00:00:00"
DAY1 = [(A, 1.0, 1), ("2020-02-01 12:00:00", 2.0, 0), ("2020-02-01 23:59:50", 4.0, 1)]
DAY2 = [("2020-02-02 00:00:00", 3.0, 0)]
OID_TOKEN2 = "65a000000000000000000001"  # the lowest _id, but its token loses
OID_KEEP = "65a000000000000000000002"
OID_LATER = "65a000000000000000000003"


@pytest.fixture(scope="module")
def built(
    tmp_path_factory: pytest.TempPathFactory, failure: Callable[..., Doc]
) -> Iterator[duckdb.DuckDBPyConnection]:
    readings = [
        _reading(A, 1.0, 1, token=2, oid=OID_TOKEN2),
        _reading(A, 1.0, 1, token=1, oid=OID_LATER),
        _reading(A, 1.0, 1, token=1, oid=OID_KEEP),
        *(_reading(ts, tp2, comp) for ts, tp2, comp in DAY1[1:] + DAY2),
    ]
    con = _build(tmp_path_factory.mktemp("dbt"), readings, [failure(row=1), failure(row=2)])
    yield con
    con.close()


def test_the_dbt_sensor_lists_match_iip_core() -> None:
    project = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text("utf-8"))
    assert tuple(project["vars"]["analog_sensors"]) == ev.ANALOG_SENSORS
    assert tuple(project["vars"]["digital_sensors"]) == ev.DIGITAL_SENSORS


def test_staging_keeps_the_canonical_copy_of_each_reading(
    built: duckdb.DuckDBPyConnection,
) -> None:
    rows = _rows(built, "select * from stg_sensor_readings order by reading_at")
    assert len(rows) == 4
    first = rows[0]
    assert first["reading_at"] == datetime(2020, 2, 1, tzinfo=UTC)
    assert (first["token"], first["copy_count"]) == (1, 3)
    assert [r["copy_count"] for r in rows[1:]] == [1, 1, 1]
    assert len({r["event_id"] for r in rows}) == 4
    assert first["tp2"] == 1.0 and first["comp"] == 1


def test_staging_picks_the_lowest_token_then_the_lower_id(
    built: duckdb.DuckDBPyConnection,
) -> None:
    (row,) = _rows(built, "select * from stg_sensor_readings where copy_count = 3")
    assert row["copy_id"] == OID_KEEP  # token 1 beats the lower _id with token 2
    assert row["token"] == 1


def test_staging_types_match_the_contract(built: duckdb.DuckDBPyConnection) -> None:
    types = dict(
        built.execute(
            "select column_name, column_type from (describe stg_sensor_readings)"
        ).fetchall()
    )
    assert types["reading_at"] == "TIMESTAMP WITH TIME ZONE"
    assert types["token"] == "BIGINT" and types["copy_count"] == "INTEGER"
    assert {types[s] for s in ANALOG} == {"DOUBLE"}
    assert {types[s] for s in DIGITAL} == {"TINYINT"}
    assert types["copy_id"] == "VARCHAR"
    assert "_id" not in types and "TP2" not in types


def test_staging_machine_events_are_typed_and_utc(built: duckdb.DuckDBPyConnection) -> None:
    rows = _rows(built, "select * from stg_machine_events order by source_row")
    assert [r["source_row"] for r in rows] == [1, 2]
    first = rows[0]
    assert first["machine_event_id"] == "failure:METROPT_COMPRESSOR_01:1"
    assert first["event_type"] == "failure"
    assert first["start_at"] == datetime(2020, 4, 18, tzinfo=UTC) == first["event_at"]
    assert first["failure_type"] == "air_leak" and first["source_failure"] == "Air leak"


def test_measurements_have_one_row_per_reading_and_sensor(
    built: duckdb.DuckDBPyConnection,
) -> None:
    rows = _rows(built, "select * from int_sensor_measurements")
    assert len(rows) == 4 * 15
    assert {r["sensor"] for r in rows} == set(ANALOG + DIGITAL)
    kinds = {r["sensor"]: r["sensor_kind"] for r in rows}
    assert {s for s, k in kinds.items() if k == "analog"} == set(ANALOG)
    noon = {
        r["sensor"]: r["value"]
        for r in rows
        if r["reading_at"] == datetime(2020, 2, 1, 12, tzinfo=UTC)
    }
    assert noon["tp2"] == 2.0 and noon["comp"] == 0.0 and noon["towers"] == 1.0


def test_the_utc_day_boundary_splits_readings(built: duckdb.DuckDBPyConnection) -> None:
    # Compare datetimes, not formatted text: this test connection is in the local time zone.
    dates = dict(
        built.execute(
            "select distinct reading_at, reading_date from int_sensor_measurements"
        ).fetchall()
    )
    assert dates[datetime(2020, 2, 1, 23, 59, 50, tzinfo=UTC)] == date(2020, 2, 1)
    assert dates[datetime(2020, 2, 2, tzinfo=UTC)] == date(2020, 2, 2)


def _metrics(con: duckdb.DuckDBPyConnection, sensor: str) -> dict[date, dict[str, Any]]:
    rows = _rows(con, f"select * from int_machine_daily_metrics where sensor = '{sensor}'")
    return {r["reading_date"]: r for r in rows}


def test_daily_metrics_for_an_analog_sensor(built: duckdb.DuckDBPyConnection) -> None:
    by_day = _metrics(built, "tp2")
    day1 = by_day[date(2020, 2, 1)]
    values = [1.0, 2.0, 4.0]
    mean = sum(values) / 3
    assert day1["reading_count"] == 3
    assert (day1["min_value"], day1["max_value"]) == (1.0, 4.0)
    assert math.isclose(day1["avg_value"], mean)
    assert math.isclose(day1["stddev_value"], math.sqrt(sum((v - mean) ** 2 for v in values) / 2))
    assert day1["on_ratio"] is None and day1["sensor_kind"] == "analog"
    day2 = by_day[date(2020, 2, 2)]
    assert day2["reading_count"] == 1 and day2["stddev_value"] is None


def test_daily_metrics_for_a_digital_sensor_and_the_day(
    built: duckdb.DuckDBPyConnection,
) -> None:
    by_day = _metrics(built, "comp")
    day1, day2 = by_day[date(2020, 2, 1)], by_day[date(2020, 2, 2)]
    assert math.isclose(day1["on_ratio"], 2 / 3) and day2["on_ratio"] == 0.0
    assert day1["sensor_kind"] == "digital"
    assert (day1["day_reading_count"], day2["day_reading_count"]) == (3, 1)
    assert day1["first_reading_at"] == datetime(2020, 2, 1, tzinfo=UTC)
    assert day1["last_reading_at"] == datetime(2020, 2, 1, 23, 59, 50, tzinfo=UTC)
    count = built.execute("select count(*) from int_machine_daily_metrics").fetchall()
    assert count == [(2 * 15,)]


def test_empty_raw_files_build_empty_models(tmp_path: Path) -> None:
    con = _build(tmp_path, [], [])
    try:
        for model in (
            "stg_sensor_readings",
            "stg_machine_events",
            "int_sensor_measurements",
            "int_machine_daily_metrics",
        ):
            assert con.execute(f"select count(*) from {model}").fetchall() == [(0,)], model
    finally:
        con.close()

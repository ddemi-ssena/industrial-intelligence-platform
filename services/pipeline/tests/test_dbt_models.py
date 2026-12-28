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
import re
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
from iip_core.processing import ANALOG_BOUNDS, reading_document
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


def _run_dbt(
    tmp_path: Path, readings: list[Doc], events: list[Doc]
) -> subprocess.CompletedProcess[str]:
    raw_dir = tmp_path / "raw"
    write_parquet(
        readings, raw_dir / "sensor_readings.parquet", raw.reading_row, raw.READINGS_SCHEMA
    )
    write_parquet(events, raw_dir / "machine_events.parquet", raw.event_row, raw.EVENTS_SCHEMA)
    (tmp_path / "marts").mkdir()  # DuckDB does not create the export folder
    dbt = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    return subprocess.run(
        [
            str(dbt), "build",
            "--project-dir", str(DBT_DIR),
            "--profiles-dir", str(DBT_DIR),
            "--target-path", str(tmp_path / "target"),
            "--log-path", str(tmp_path / "logs"),
            "--vars", json.dumps({"raw_dir": raw_dir.as_posix()}),
        ],
        env={
            **os.environ,
            "IIP_DUCKDB_PATH": str(tmp_path / "iip.duckdb"),
            "IIP_MARTS_DIR": (tmp_path / "marts").as_posix(),
        },
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )  # fmt: skip


def _build(tmp_path: Path, readings: list[Doc], events: list[Doc]) -> duckdb.DuckDBPyConnection:
    result = _run_dbt(tmp_path, readings, events)
    assert result.returncode == 0, result.stdout[-3000:]
    (tmp_path / "dbt_output.txt").write_text(result.stdout, "utf-8")
    return duckdb.connect(str(tmp_path / "iip.duckdb"), read_only=True)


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
def built_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("dbt")


@pytest.fixture(scope="module")
def built(
    built_dir: Path, failure: Callable[..., Doc], anomaly: Callable[..., Doc]
) -> Iterator[duckdb.DuckDBPyConnection]:
    readings = [
        _reading(A, 1.0, 1, token=2, oid=OID_TOKEN2),
        _reading(A, 1.0, 1, token=1, oid=OID_LATER),
        _reading(A, 1.0, 1, token=1, oid=OID_KEEP),
        *(_reading(ts, tp2, comp) for ts, tp2, comp in DAY1[1:] + DAY2),
    ]
    # Row 3 overlaps fixture day 1 only: it ends at 01:00 UTC on 2020-02-01.
    overlapping = failure(row=3) | {
        "timestamp": datetime(2020, 1, 31, 22, tzinfo=UTC),
        "start": datetime(2020, 1, 31, 22, tzinfo=UTC),
        "end": datetime(2020, 2, 1, 1, tzinfo=UTC),
    }
    # Anomalies on readings A (inside row 3's interval) and DAY2 (outside every interval).
    flagged = [anomaly(A, score=0.9), anomaly(DAY2[0][0], score=0.4, version="2")]
    events = [failure(row=1), failure(row=2), overlapping, *flagged]
    con = _build(built_dir, readings, events)
    yield con
    con.close()


def test_the_dbt_sensor_lists_match_iip_core() -> None:
    project = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text("utf-8"))
    assert tuple(project["vars"]["analog_sensors"]) == ev.ANALOG_SENSORS
    assert tuple(project["vars"]["digital_sensors"]) == ev.DIGITAL_SENSORS


def test_the_dbt_analog_bounds_match_iip_core() -> None:
    project = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text("utf-8"))
    bounds = {name: tuple(pair) for name, pair in project["vars"]["analog_bounds"].items()}
    assert bounds == dict(ANALOG_BOUNDS)


def test_duplicate_copies_warn_without_failing_the_build(
    built: duckdb.DuckDBPyConnection, built_dir: Path
) -> None:
    output = (built_dir / "dbt_output.txt").read_text("utf-8")
    assert "warn_duplicate_reading_copies" in output
    assert "WARN=1" in output and "ERROR=0" in output


def test_an_out_of_range_reading_fails_the_build(tmp_path: Path) -> None:
    result = _run_dbt(tmp_path, [_reading(A, 25.0, 1)], [])
    assert result.returncode != 0
    assert "in_range_stg_sensor_readings_tp2" in result.stdout
    assert re.search(r"ERROR=[1-9]", result.stdout), result.stdout[-3000:]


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
    rows = _rows(built, "select * from stg_machine_events where event_type = 'failure' order by 1")
    assert [r["source_row"] for r in rows] == [1, 2, 3]
    assert all(r["score"] is None and r["event_id"] is None for r in rows)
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


def test_dim_date_spans_the_reading_days(built: duckdb.DuckDBPyConnection) -> None:
    rows = _rows(built, "select * from dim_date order by date_day")
    assert [r["date_day"] for r in rows] == [date(2020, 2, 1), date(2020, 2, 2)]
    first = rows[0]  # 2020-02-01 was a Saturday
    assert (first["year"], first["month"], first["day"]) == (2020, 2, 1)
    assert (first["iso_day_of_week"], first["is_weekend"]) == (6, True)


def test_dim_machine_counts_readings_and_failures(built: duckdb.DuckDBPyConnection) -> None:
    (row,) = _rows(built, "select * from dim_machine")
    assert row["machine_id"] == ev.DEFAULT_MACHINE_ID
    assert (row["reading_count"], row["failure_event_count"]) == (4, 3)
    assert row["first_reading_at"] == datetime(2020, 2, 1, tzinfo=UTC)
    assert row["last_reading_at"] == datetime(2020, 2, 2, tzinfo=UTC)


def test_fct_sensor_readings_has_one_row_per_reading(built: duckdb.DuckDBPyConnection) -> None:
    rows = _rows(built, "select * from fct_sensor_readings order by reading_at")
    assert len(rows) == len({r["event_id"] for r in rows}) == 4
    assert [r["reading_date"] for r in rows] == [date(2020, 2, 1)] * 3 + [date(2020, 2, 2)]
    assert (rows[0]["tp2"], rows[0]["comp"]) == (1.0, 1)
    assert set(rows[0]) == {
        "event_id", "machine_id", "reading_at", "reading_date", "processing_version",
        *ANALOG, *DIGITAL,
    }  # fmt: skip


def test_fct_machine_health_has_daily_facts(built: duckdb.DuckDBPyConnection) -> None:
    rows = _rows(built, "select * from fct_machine_health order by reading_date")
    day1, day2 = rows
    assert (day1["day_reading_count"], day2["day_reading_count"]) == (3, 1)
    assert day1["max_gap_seconds"] == 43200.0  # 00:00 -> 12:00 beats 12:00 -> 23:59:50
    assert day2["max_gap_seconds"] is None
    assert (day1["failure_overlap_count"], day1["in_failure_window"]) == (1, True)
    assert (day1["anomaly_count"], day2["anomaly_count"]) == (1, 1)
    assert (day2["failure_overlap_count"], day2["in_failure_window"]) == (0, False)
    assert day1["avg_oil_temperature"] == day1["avg_motor_current"] == 2.25
    assert day1["avg_reservoirs"] == 2.25
    assert math.isclose(day1["comp_on_ratio"], 2 / 3) and day2["comp_on_ratio"] == 0.0
    assert day1["last_reading_at"] == datetime(2020, 2, 1, 23, 59, 50, tzinfo=UTC)


def test_fct_sensor_daily_stats_has_every_sensor_day(built: duckdb.DuckDBPyConnection) -> None:
    rows = _rows(built, "select * from fct_sensor_daily_stats")
    assert len(rows) == 2 * 15
    by_key = {(r["sensor"], r["reading_date"].day): r for r in rows}
    tp2, comp = by_key["tp2", 1], by_key["comp", 1]
    assert (tp2["sensor_kind"], comp["sensor_kind"]) == ("analog", "digital")
    assert (tp2["reading_count"], tp2["min_value"], tp2["max_value"]) == (3, 1.0, 4.0)
    assert math.isclose(tp2["avg_value"], 7 / 3)
    assert math.isclose(tp2["stddev_value"], math.sqrt(7 / 3))  # of 1, 2, 4
    assert (comp["reading_count"], comp["min_value"], comp["max_value"]) == (3, 0.0, 1.0)
    assert math.isclose(comp["avg_value"], 2 / 3)
    assert math.isclose(comp["stddev_value"], math.sqrt(1 / 3))  # of 1, 0, 1
    single = by_key["tp2", 2]
    assert (single["reading_count"], single["avg_value"]) == (1, 3.0)
    assert single["stddev_value"] is None


def test_fct_anomaly_events_has_one_row_per_anomaly(built: duckdb.DuckDBPyConnection) -> None:
    rows = _rows(built, "select * from fct_anomaly_events order by anomaly_at")
    inside, outside = rows
    assert inside["anomaly_id"] == f"anomaly:{inside['event_id']}"
    assert inside["anomaly_at"] == datetime(2020, 2, 1, tzinfo=UTC)
    assert (inside["anomaly_date"], outside["anomaly_date"]) == (date(2020, 2, 1), date(2020, 2, 2))
    assert (inside["score"], inside["model_version"]) == (0.9, "1")
    assert (outside["score"], outside["model_version"]) == (0.4, "2")
    assert (inside["in_failure_window"], outside["in_failure_window"]) == (True, False)
    readings = {r["event_id"] for r in _rows(built, "select event_id from fct_sensor_readings")}
    assert {inside["event_id"], outside["event_id"]} <= readings


def test_a_day_without_anomalies_counts_zero(tmp_path: Path, failure: Callable[..., Doc]) -> None:
    con = _build(tmp_path, [_reading(A, 1.0, 1)], [failure(row=1)])
    try:
        assert _rows(con, "select anomaly_count from fct_machine_health") == [{"anomaly_count": 0}]
        assert con.execute("select count(*) from fct_anomaly_events").fetchall() == [(0,)]
    finally:
        con.close()


MARTS = (
    "dim_date",
    "dim_machine",
    "fct_sensor_readings",
    "fct_machine_health",
    "fct_sensor_daily_stats",
    "fct_anomaly_events",
)


def test_every_mart_is_exported_to_parquet(
    built: duckdb.DuckDBPyConnection, built_dir: Path
) -> None:
    for mart in MARTS:
        path = built_dir / "marts" / f"{mart}.parquet"
        assert path.is_file(), mart
        exported = built.execute(f"select * from read_parquet('{path.as_posix()}')").fetchall()
        model = built.execute(f"select * from {mart}").fetchall()
        assert sorted(map(repr, exported)) == sorted(map(repr, model)), mart
        columns = [c[0] for c in built.execute(f"describe {mart}").fetchall()]
        file_columns = [
            c[0] for c in built.execute(f"describe select * from '{path.as_posix()}'").fetchall()
        ]
        assert file_columns == columns, mart


def test_empty_raw_files_build_empty_models(tmp_path: Path) -> None:
    con = _build(tmp_path, [], [])
    try:
        for model in (
            "stg_sensor_readings",
            "stg_machine_events",
            "int_sensor_measurements",
            "int_machine_daily_metrics",
            *MARTS,
        ):
            assert con.execute(f"select count(*) from {model}").fetchall() == [(0,)], model
        for mart in MARTS:
            path = (tmp_path / "marts" / f"{mart}.parquet").as_posix()
            assert con.execute(f"select count(*) from '{path}'").fetchall() == [(0,)], mart
            schema = con.execute(f"describe select * from '{path}'").fetchall()
            assert len(schema) == len(con.execute(f"describe {mart}").fetchall()) > 0, mart
    finally:
        con.close()

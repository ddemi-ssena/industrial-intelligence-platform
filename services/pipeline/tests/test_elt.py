"""The dbt step and quality gate of `iip_elt`: pure summary and gate rules, then the real dbt
project on fixture Parquet under `tmp_path` (no Docker, MongoDB or `warehouse/`)."""

import os
import re
import sys
import tomllib
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from iip_pipeline import raw
from iip_pipeline.elt import (
    DbtCrashError,
    DbtSummary,
    QualityGateError,
    quality_gate,
    run_dbt_build,
    summarize,
)
from iip_pipeline.extract import write_parquet

Doc = dict[str, Any]
DBT_DIR = Path(__file__).parents[3] / "dbt"
DBT_BIN = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")


def _results(*pairs: tuple[str, str]) -> dict[str, Any]:
    return {
        "elapsed_time": 1.5,
        "results": [{"unique_id": node, "status": status} for node, status in pairs],
    }


def _summary(exit_code: int = 0, *pairs: tuple[str, str]) -> DbtSummary:
    return summarize(_results(*pairs), exit_code)


ROOT = Path(__file__).parents[3]


def test_the_airflow_image_pins_the_locked_dbt_versions() -> None:
    lock = tomllib.loads((ROOT / "uv.lock").read_text("utf-8"))
    locked = {p["name"]: p["version"] for p in lock["package"]}
    dockerfile = (ROOT / "infra" / "compose" / "airflow" / "Dockerfile").read_text("utf-8")
    pins = dict(re.findall(r'"(dbt-core|dbt-duckdb|duckdb)==([^"]+)"', dockerfile))
    assert pins == {name: locked[name] for name in ("dbt-core", "dbt-duckdb", "duckdb")}


def test_summarize_counts_every_status_and_sorts_nodes() -> None:
    summary = _summary(
        1,
        ("model.iip.b", "success"),
        ("test.iip.t2", "fail"),
        ("test.iip.t1", "error"),
        ("model.iip.a", "skipped"),
        ("test.iip.w", "warn"),
        ("test.iip.p", "pass"),
    )
    assert summary == {
        "exit_code": 1,
        "counts": {"success": 1, "pass": 1, "warn": 1, "fail": 1, "error": 1, "skipped": 1},
        "failing": ["model.iip.a", "test.iip.t1", "test.iip.t2"],
        "warnings": ["test.iip.w"],
        "elapsed_seconds": 1.5,
    }


def test_an_unknown_status_is_failing() -> None:
    summary = _summary(0, ("test.iip.x", "runtime error"))
    assert summary["failing"] == ["test.iip.x"]
    assert sum(summary["counts"].values()) == 0


def test_the_gate_passes_a_clean_build() -> None:
    report = quality_gate(_summary(0, ("model.iip.m", "success"), ("test.iip.t", "pass")), 10)
    assert report == "quality gate passed: 1 pass, 1 success, 0 warn; 10 readings"


def test_the_gate_reports_warnings_without_failing() -> None:
    report = quality_gate(_summary(0, ("test.iip.dup", "warn")), 10)
    assert report.splitlines() == [
        "quality gate passed: 0 pass, 0 success, 1 warn; 10 readings",
        "warnings: test.iip.dup",
    ]


@pytest.mark.parametrize("status", ["fail", "error", "skipped"])
def test_the_gate_fails_on_a_failing_node(status: str) -> None:
    with pytest.raises(QualityGateError, match=r"failing nodes: test\.iip\.bad"):
        quality_gate(_summary(1, ("test.iip.ok", "pass"), ("test.iip.bad", status)), 10)


def test_the_gate_fails_on_exit_one_without_failing_nodes() -> None:
    with pytest.raises(QualityGateError, match="dbt exited 1 without failing nodes"):
        quality_gate(_summary(1, ("test.iip.ok", "pass")), 10)


def test_the_gate_fails_on_zero_readings() -> None:
    with pytest.raises(QualityGateError, match="zero readings extracted"):
        quality_gate(_summary(0, ("test.iip.ok", "pass")), 0)


def _env(tmp_path: Path, readings: list[Doc], **extra: str) -> dict[str, str]:
    raw_dir = tmp_path / "raw"
    write_parquet(
        readings, raw_dir / "sensor_readings.parquet", raw.reading_row, raw.READINGS_SCHEMA
    )
    write_parquet([], raw_dir / "machine_events.parquet", raw.event_row, raw.EVENTS_SCHEMA)
    (tmp_path / "marts").mkdir()
    return {
        **os.environ,
        "IIP_DBT_BIN": str(DBT_BIN),
        "IIP_DBT_PROJECT_DIR": DBT_DIR.as_posix(),
        "IIP_RAW_DIR": raw_dir.as_posix(),
        "IIP_DUCKDB_PATH": (tmp_path / "iip.duckdb").as_posix(),
        "IIP_MARTS_DIR": (tmp_path / "marts").as_posix(),
        **extra,
    }


def test_a_clean_build_passes_the_gate(tmp_path: Path, reading: Callable[..., Doc]) -> None:
    summary = run_dbt_build(_env(tmp_path, [reading(0), reading(10)]))
    assert summary["exit_code"] == 0 and summary["failing"] == []
    assert summary["counts"]["pass"] > 0 and summary["counts"]["success"] > 0
    assert quality_gate(summary, 2).startswith("quality gate passed:")
    assert (tmp_path / "marts" / "fct_sensor_readings.parquet").is_file()


def test_an_out_of_range_reading_fails_the_gate(
    tmp_path: Path, reading: Callable[..., Doc]
) -> None:
    bad = reading(0) | {"TP2": 25.0}
    summary = run_dbt_build(_env(tmp_path, [bad]))
    assert summary["exit_code"] == 1
    assert any(
        n.startswith("test.iip.in_range_stg_sensor_readings_tp2") for n in summary["failing"]
    )
    assert any(n.startswith("model.iip.fct_") for n in summary["failing"])  # skipped marts
    with pytest.raises(QualityGateError, match="in_range_stg_sensor_readings_tp2"):
        quality_gate(summary, 1)
    assert not (tmp_path / "marts" / "fct_sensor_readings.parquet").exists()


def test_a_missing_project_is_a_crash(tmp_path: Path, reading: Callable[..., Doc]) -> None:
    env = _env(tmp_path, [reading(0)], IIP_DBT_PROJECT_DIR=(tmp_path / "nope").as_posix())
    with pytest.raises(DbtCrashError, match="dbt build exited"):
        run_dbt_build(env)


def test_a_missing_dbt_binary_is_a_crash(tmp_path: Path) -> None:
    env = {**os.environ, "IIP_DBT_BIN": (tmp_path / "no-dbt").as_posix()}
    with pytest.raises(DbtCrashError, match="cannot start dbt"):
        run_dbt_build(env)

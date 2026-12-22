import json
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from iip_pipeline import extract as ex
from iip_pipeline import raw
from iip_pipeline.settings import settings_from_env

Doc = dict[str, Any]


def test_documents_are_written_in_batches_and_counted(
    tmp_path: Path, reading: Callable[..., Doc]
) -> None:
    docs = [reading(second=s) for s in range(0, 50, 10)]
    dest = tmp_path / "raw" / "sensor_readings.parquet"
    rows = ex.write_parquet(docs, dest, raw.reading_row, raw.READINGS_SCHEMA, batch_size=2)
    assert rows == 5
    table = pq.read_table(dest)
    assert table.schema.equals(raw.READINGS_SCHEMA)
    assert table.column("event_id").to_pylist() == [d["event_id"] for d in docs]
    assert pq.ParquetFile(dest).metadata.num_row_groups == 3
    assert [p.name for p in dest.parent.iterdir()] == [dest.name]


def test_an_empty_collection_gives_a_valid_empty_file(tmp_path: Path) -> None:
    dest = tmp_path / "machine_events.parquet"
    assert ex.write_parquet([], dest, raw.event_row, raw.EVENTS_SCHEMA) == 0
    table = pq.read_table(dest)
    assert table.num_rows == 0 and table.schema.equals(raw.EVENTS_SCHEMA)


def test_a_failure_mid_write_leaves_the_previous_file_untouched(
    tmp_path: Path, reading: Callable[..., Doc]
) -> None:
    dest = tmp_path / "sensor_readings.parquet"
    ex.write_parquet([reading()], dest, raw.reading_row, raw.READINGS_SCHEMA)
    before = dest.read_bytes()
    bad = reading(second=20)
    bad["TP2"] = "broken"

    def docs() -> Iterator[Doc]:
        for second in range(0, 6):
            yield reading(second=second)
        yield bad

    with pytest.raises(raw.RawShapeError, match=str(bad["_id"])):
        ex.write_parquet(docs(), dest, raw.reading_row, raw.READINGS_SCHEMA, batch_size=2)
    assert dest.read_bytes() == before
    assert sorted(p.name for p in tmp_path.iterdir()) == ["sensor_readings.parquet"]


def test_a_source_error_also_leaves_the_previous_file_untouched(
    tmp_path: Path, failure: Callable[..., Doc]
) -> None:
    dest = tmp_path / "machine_events.parquet"
    ex.write_parquet([failure()], dest, raw.event_row, raw.EVENTS_SCHEMA)
    before = dest.read_bytes()

    def docs() -> Iterator[Doc]:
        yield failure(row=2)
        raise ConnectionError("network went away")

    with pytest.raises(ConnectionError):
        ex.write_parquet(docs(), dest, raw.event_row, raw.EVENTS_SCHEMA)
    assert dest.read_bytes() == before
    assert [p.name for p in dest.parent.iterdir()] == [dest.name]


def test_the_manifest_names_the_run_and_the_counts(tmp_path: Path) -> None:
    now = datetime(2026, 12, 22, 21, 30, 5, 123000, tzinfo=timezone(timedelta(hours=3)))
    path = ex.write_manifest(tmp_path, "iip", {"sensor_readings": 73456, "machine_events": 4}, now)
    assert path == tmp_path / "_manifest.json"
    assert json.loads(path.read_text("utf-8")) == {
        "extracted_at": "2026-12-22T18:30:05.123000Z",
        "database": "iip",
        "tables": {"sensor_readings": 73456, "machine_events": 4},
    }
    assert [p.name for p in tmp_path.iterdir()] == ["_manifest.json"]


def test_settings_read_the_environment_and_hide_the_password() -> None:
    settings = settings_from_env(
        {
            "MONGO_ROOT_USERNAME": "u",
            "MONGO_ROOT_PASSWORD": "secret-value",
            "MONGO_HOST": "mongo",
            "IIP_RAW_DIR": "/opt/iip/warehouse/raw",
        }
    )
    assert (settings.mongo_host, settings.mongo_port, settings.mongo_database) == (
        "mongo",
        27017,
        "iip",
    )
    assert settings.raw_dir == Path("/opt/iip/warehouse/raw")
    assert "secret-value" not in repr(settings)


def test_settings_default_to_the_host_layout() -> None:
    settings = settings_from_env({"MONGO_ROOT_USERNAME": "u", "MONGO_ROOT_PASSWORD": "p"})
    assert settings.mongo_host == "localhost"
    assert settings.raw_dir == Path("warehouse/raw")


@pytest.mark.parametrize(
    ("env", "message"),
    [
        ({}, "MONGO_ROOT_USERNAME and MONGO_ROOT_PASSWORD not set"),
        ({"MONGO_ROOT_USERNAME": "u", "MONGO_ROOT_PASSWORD": "p", "MONGO_PORT": "x"}, "MONGO_PORT"),
    ],
)
def test_bad_settings_are_reported(env: dict[str, str], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        settings_from_env(env)


def test_the_manifest_time_is_utc() -> None:
    body = ex.manifest("iip", {}, datetime(2026, 1, 1, tzinfo=UTC))
    assert body["extracted_at"] == "2026-01-01T00:00:00Z"


def test_another_writer_s_temporary_file_is_left_alone(tmp_path: Path) -> None:
    dest = tmp_path / "machine_events.parquet"
    other = tmp_path / "machine_events.parquet.0123.tmp"
    other.write_bytes(b"another run is writing this")
    ex.write_parquet([], dest, raw.event_row, raw.EVENTS_SCHEMA)
    assert other.read_bytes() == b"another run is writing this"
    assert sorted(p.name for p in tmp_path.iterdir()) == [dest.name, other.name]

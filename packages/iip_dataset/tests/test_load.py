from pathlib import Path

import pandas as pd
import pytest
from iip_dataset import load, schema
from iip_dataset.errors import SchemaError
from pandas.testing import assert_frame_equal

FIXTURE = Path(__file__).parent / "fixtures" / "metropt3_sample.csv"


def test_loader_applies_contract_dtypes() -> None:
    df = load.load_raw_csv(FIXTURE)

    assert list(df.columns) == [
        "index",
        "timestamp",
        "timestamp_parsed",
        *schema.SENSOR_COLUMNS,
    ]
    assert df["index"].dtype == "int64"
    assert pd.api.types.is_string_dtype(df["timestamp"])
    assert df["timestamp_parsed"].dtype == "datetime64[ns]"
    assert all(df[c].dtype == "float64" for c in schema.SENSOR_COLUMNS)


def test_literal_timestamp_and_file_order_are_preserved() -> None:
    df = load.load_raw_csv(FIXTURE)

    # The fixture is deliberately out of order and has a repeated timestamp.
    assert df["index"].tolist() == [0, 10, 30, 20, 40]
    assert df["timestamp"].tolist() == [
        "2020-02-01 00:00:00",
        "2020-02-01 00:00:10",
        "2020-02-01 00:00:29",
        "2020-02-01 00:00:19",
        "2020-02-01 00:00:29",
    ]
    assert df["timestamp_parsed"].iloc[1] == pd.Timestamp("2020-02-01 00:00:10")
    assert df["timestamp_parsed"].dt.tz is None


def test_missing_sensor_values_stay_nan() -> None:
    df = load.load_raw_csv(FIXTURE)

    assert pd.isna(df.loc[3, "TP2"])
    assert pd.isna(df.loc[3, "COMP"])
    assert df.drop(index=3)[list(schema.SENSOR_COLUMNS)].notna().all().all()


def _write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "bad.csv"
    path.write_text(text, encoding="utf-8")
    return path


def _sample_lines() -> list[str]:
    return FIXTURE.read_text(encoding="utf-8").splitlines()


def test_missing_column_is_rejected(tmp_path: Path) -> None:
    lines = [line.rsplit(",", 1)[0] for line in _sample_lines()]

    with pytest.raises(SchemaError, match=r"missing=\['Caudal_impulses'\]"):
        load.load_raw_csv(_write(tmp_path, "\n".join(lines)))


def test_unexpected_column_is_rejected(tmp_path: Path) -> None:
    lines = _sample_lines()
    lines[0] += ",Extra"

    with pytest.raises(SchemaError, match=r"unexpected=\['Extra'\]"):
        load.load_raw_csv(_write(tmp_path, "\n".join(lines)))


def test_non_numeric_sensor_value_is_rejected(tmp_path: Path) -> None:
    lines = _sample_lines()
    lines[1] = lines[1].replace("9.358", "high", 1)

    with pytest.raises(SchemaError, match="column contract"):
        load.load_raw_csv(_write(tmp_path, "\n".join(lines)))


def test_malformed_timestamp_is_rejected(tmp_path: Path) -> None:
    lines = _sample_lines()
    lines[1] = lines[1].replace("2020-02-01 00:00:00", "01/02/2020 00:00")

    with pytest.raises(SchemaError, match="column contract"):
        load.load_raw_csv(_write(tmp_path, "\n".join(lines)))


def test_parquet_round_trip_is_lossless(tmp_path: Path) -> None:
    df = load.load_raw_csv(FIXTURE)
    path = tmp_path / "out" / "metropt3.parquet"

    load.write_parquet(df, path)

    assert_frame_equal(load.load_parquet(path), df)
    assert sorted(p.name for p in path.parent.iterdir()) == ["metropt3.parquet"]

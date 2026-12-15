from pathlib import Path

import pandas as pd
import pytest
from iip_dataset.errors import SchemaError
from iip_dataset.reference import load_failure_intervals

COMMITTED = Path(__file__).parents[3] / "data" / "reference" / "failure_intervals.csv"
HEADER = "row,source_nr,start,end,failure,severity,report"


def _write(tmp_path: Path, *lines: str) -> Path:
    path = tmp_path / "failure_intervals.csv"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_valid_file_parses_times_and_keeps_text(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        HEADER,
        "1,#1,2020-04-18 00:00:00,2020-04-18 23:59:00,Air leak,High stress,",
        "2,#1,2020-05-29 23:30:00,2020-05-30 06:00:00,Air Leak,High stress,Maintenance on 30Apr",
    )

    df = load_failure_intervals(path)

    assert df["row"].tolist() == [1, 2]
    assert df["source_nr"].tolist() == ["#1", "#1"]
    assert df["start"].dtype == "datetime64[ns]"
    assert df.loc[1, "end"] == pd.Timestamp("2020-05-30 06:00:00")
    assert df["report"].tolist() == ["", "Maintenance on 30Apr"]


def test_missing_column_is_rejected(tmp_path: Path) -> None:
    path = _write(tmp_path, "row,start,end", "1,2020-04-18 00:00:00,2020-04-18 23:59:00")

    with pytest.raises(SchemaError, match="unexpected columns"):
        load_failure_intervals(path)


def test_bad_timestamp_is_rejected(tmp_path: Path) -> None:
    path = _write(tmp_path, HEADER, "1,#1,4/18/2020 0:00,2020-04-18 23:59:00,Air leak,High,")

    with pytest.raises(SchemaError, match="invalid value"):
        load_failure_intervals(path)


def test_end_not_after_start_is_rejected(tmp_path: Path) -> None:
    path = _write(tmp_path, HEADER, "7,#1,2020-04-18 10:00:00,2020-04-18 10:00:00,Air leak,High,")

    with pytest.raises(SchemaError, match=r"rows \[7\]"):
        load_failure_intervals(path)


def test_committed_file_matches_the_dataset_pdf() -> None:
    df = load_failure_intervals(COMMITTED)

    assert df["row"].tolist() == [1, 2, 3, 4]
    assert df["source_nr"].tolist() == ["#1", "#1", "#3", "#4"]
    assert df["start"].tolist() == [
        pd.Timestamp("2020-04-18 00:00:00"),
        pd.Timestamp("2020-05-29 23:30:00"),
        pd.Timestamp("2020-06-05 10:00:00"),
        pd.Timestamp("2020-07-15 14:30:00"),
    ]
    assert df["end"].tolist() == [
        pd.Timestamp("2020-04-18 23:59:00"),
        pd.Timestamp("2020-05-30 06:00:00"),
        pd.Timestamp("2020-06-07 14:30:00"),
        pd.Timestamp("2020-07-15 19:00:00"),
    ]
    assert set(df["severity"]) == {"High stress"}
    assert df.loc[0, "report"] == ""

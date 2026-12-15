from __future__ import annotations

from typing import TYPE_CHECKING

import pandas as pd
import pytest
from iip_dataset import schema
from iip_ml.eda import timeseries as t

if TYPE_CHECKING:
    from conftest import FrameFactory


def _intervals(*rows: tuple[int, str, str]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "row": [r[0] for r in rows],
            "start": pd.to_datetime([r[1] for r in rows]),
            "end": pd.to_datetime([r[2] for r in rows]),
        }
    )


def _every_10s(start: str, count: int, first_index: int = 0) -> list[str]:
    base = pd.Timestamp(start)
    return [
        (base + pd.Timedelta(seconds=10 * i)).strftime("%Y-%m-%d %H:%M:%S") for i in range(count)
    ]


def test_hourly_averages_and_keeps_empty_hours_nan(make_frame: FrameFactory) -> None:
    df = make_frame(
        [
            (0, "2020-02-01 00:00:00", {"TP2": 1.0, "COMP": 0.0}),
            (10, "2020-02-01 00:30:00", {"TP2": 3.0, "COMP": 1.0}),
            (20, "2020-02-01 02:00:00", {"TP2": 5.0, "COMP": 1.0}),
        ]
    )

    result = t.hourly(df)

    assert list(result.index) == list(pd.date_range("2020-02-01 00:00", periods=3, freq="1h"))
    assert result.loc["2020-02-01 00:00", "TP2"] == 2.0
    assert result.loc["2020-02-01 00:00", "COMP"] == 0.5
    assert pd.isna(result.loc["2020-02-01 01:00", "TP2"])


def test_correlations_cover_all_sensors(make_frame: FrameFactory) -> None:
    df = make_frame(
        [
            (i * 10, ts, {"TP2": float(i), "TP3": 2.0 * i, "H1": -float(i)})
            for i, ts in enumerate(_every_10s("2020-02-01 00:00:00", 5))
        ]
    )

    result = t.correlations(df)

    assert list(result.columns) == list(schema.SENSOR_COLUMNS)
    assert result.loc["TP2", "TP3"] == pytest.approx(1.0)
    assert result.loc["TP2", "H1"] == pytest.approx(-1.0)


def test_window_coverage_counts_rows_and_expected(make_frame: FrameFactory) -> None:
    times = _every_10s("2020-02-01 00:00:00", 7)  # 00:00:00 .. 00:01:00
    df = make_frame([(i * 10, ts, {}) for i, ts in enumerate(times)])
    intervals = _intervals((1, "2020-02-01 00:00:00", "2020-02-01 00:01:00"))

    row = t.window_coverage(df, intervals).iloc[0]

    assert row["rows"] == 7
    assert row["expected_rows"] == 6.0
    assert row["duration_h"] == pytest.approx(1 / 60)
    assert row["longest_gap_h"] == 0.0


def test_window_with_no_rows_inside_a_gap(make_frame: FrameFactory) -> None:
    df = make_frame(
        [
            (0, "2020-02-01 00:00:00", {}),
            (10, "2020-02-01 05:00:00", {}),
        ]
    )
    intervals = _intervals((3, "2020-02-01 01:00:00", "2020-02-01 02:00:00"))

    row = t.window_coverage(df, intervals).iloc[0]

    assert row["rows"] == 0
    assert row["coverage_pct"] == 0.0
    assert row["longest_gap_h"] == 5.0


def test_gap_touching_window_end_is_reported(make_frame: FrameFactory) -> None:
    df = make_frame(
        [
            (0, "2020-02-01 00:00:00", {}),
            (10, "2020-02-01 00:30:00", {}),
            (20, "2020-02-01 03:30:00", {}),
        ]
    )
    intervals = _intervals((1, "2020-02-01 00:00:00", "2020-02-01 01:00:00"))

    row = t.window_coverage(df, intervals).iloc[0]

    assert row["rows"] == 2
    assert row["longest_gap_h"] == 3.0


def test_window_summaries_compare_inside_and_outside(make_frame: FrameFactory) -> None:
    df = make_frame(
        [
            (0, "2020-02-01 00:00:00", {"TP2": 1.0, "COMP": 0.0}),
            (10, "2020-02-01 00:00:10", {"TP2": 3.0, "COMP": 1.0}),
            (20, "2020-02-01 00:00:20", {"TP2": 9.0, "COMP": 1.0}),
            (30, "2020-02-01 00:00:30", {"TP2": 11.0, "COMP": 1.0}),
        ]
    )
    intervals = _intervals(
        (1, "2020-02-01 00:00:20", "2020-02-01 00:00:30"),
        (2, "2020-03-01 00:00:00", "2020-03-01 01:00:00"),
    )

    result = t.window_summaries(df, intervals).set_index("sensor")

    assert list(result.columns) == ["statistic", "outside", "row 1", "row 2"]
    assert result.loc["TP2", "statistic"] == "median"
    assert result.loc["TP2", "outside"] == 2.0
    assert result.loc["TP2", "row 1"] == 10.0
    assert pd.isna(result.loc["TP2", "row 2"])
    assert result.loc["COMP", "statistic"] == "active %"
    assert result.loc["COMP", "outside"] == 50.0
    assert result.loc["COMP", "row 1"] == 100.0


def test_label_share(make_frame: FrameFactory) -> None:
    times = _every_10s("2020-02-01 00:00:00", 10)
    df = make_frame([(i * 10, ts, {}) for i, ts in enumerate(times)])
    intervals = _intervals(
        (1, "2020-02-01 00:00:00", "2020-02-01 00:00:10"),
        (2, "2020-02-01 00:00:10", "2020-02-01 00:00:20"),  # overlaps row 1 at 00:00:10
    )

    result = t.label_share(df, intervals)

    assert (result.inside_rows, result.outside_rows) == (3, 7)
    assert result.inside_percent == 30.0

from __future__ import annotations

import math
from typing import TYPE_CHECKING

import pandas as pd
from iip_dataset import schema
from iip_ml.eda import profile as p

if TYPE_CHECKING:
    from conftest import FrameFactory


def test_overview_reports_size_and_time_range(regular: pd.DataFrame) -> None:
    result = p.overview(regular)

    assert (result.rows, result.columns) == (4, 18)
    assert result.start == pd.Timestamp("2020-02-01 00:00:00")
    assert result.end == pd.Timestamp("2020-02-01 00:00:30")
    assert result.memory_mb > 0


def test_missing_values_zero_when_complete(regular: pd.DataFrame) -> None:
    result = p.missing_values(regular)

    assert len(result) == 18
    assert result["missing"].sum() == 0
    assert result["percent"].sum() == 0.0


def test_missing_values_counts_and_percent(make_frame: FrameFactory) -> None:
    df = make_frame(
        [
            (0, "2020-02-01 00:00:00", {"TP2": math.nan}),
            (10, "2020-02-01 00:00:10", {"TP2": math.nan, "COMP": math.nan}),
            (20, "2020-02-01 00:00:20", {}),
            (30, "2020-02-01 00:00:30", {}),
        ]
    )

    result = p.missing_values(df).set_index("column")

    assert result.loc["TP2", "missing"] == 2
    assert result.loc["TP2", "percent"] == 50.0
    assert result.loc["COMP", "missing"] == 1


def test_duplicates_none_for_regular_frame(regular: pd.DataFrame) -> None:
    assert p.duplicates(regular) == p.Duplicates(0, 0, 0, 0)


def test_duplicates_counts_identical_rows_shared_timestamps_and_index(
    make_frame: FrameFactory,
) -> None:
    df = make_frame(
        [
            (0, "2020-02-01 00:00:00", {}),
            (10, "2020-02-01 00:00:00", {}),  # identical apart from index
            (20, "2020-02-01 00:00:00", {"TP2": 2.0}),  # same timestamp, different value
            (20, "2020-02-01 00:00:20", {}),  # repeated index
        ]
    )

    result = p.duplicates(df)

    assert result.identical_row_copies == 1
    assert result.rows_sharing_a_timestamp == 3
    assert result.duplicated_timestamps == 1
    assert result.duplicated_index_values == 1


def test_duplicates_all_identical(make_frame: FrameFactory) -> None:
    df = make_frame([(i * 10, "2020-02-01 00:00:00", {}) for i in range(3)])

    result = p.duplicates(df)

    assert result.identical_row_copies == 2
    assert result.rows_sharing_a_timestamp == 3
    assert result.duplicated_timestamps == 1


def test_ordering_regular_frame(regular: pd.DataFrame) -> None:
    result = p.ordering(regular)

    assert result.timestamp_monotonic and result.index_monotonic
    assert result.backwards_time_steps == 0
    assert result.index_steps.to_dict("records") == [{"step": 10, "count": 3}]


def test_ordering_detects_unsorted_rows(make_frame: FrameFactory) -> None:
    df = make_frame(
        [
            (0, "2020-02-01 00:00:00", {}),
            (20, "2020-02-01 00:00:20", {}),
            (10, "2020-02-01 00:00:10", {}),
            (30, "2020-02-01 00:00:30", {}),
        ]
    )

    result = p.ordering(df)

    assert not result.timestamp_monotonic
    assert not result.index_monotonic
    assert result.backwards_time_steps == 1


def test_sampling_reports_modal_delta_and_largest_gap(make_frame: FrameFactory) -> None:
    df = make_frame(
        [
            (0, "2020-02-01 00:00:00", {}),
            (10, "2020-02-01 00:00:10", {}),
            (20, "2020-02-01 00:00:20", {}),
            (30, "2020-02-01 01:00:20", {}),  # one-hour gap
            (40, "2020-02-01 01:00:30", {}),
        ]
    )

    result = p.sampling(df)

    assert result.modal_delta_s == 10.0
    assert result.modal_share == 75.0
    assert result.delta_quantiles_s[0.5] == 10.0
    gap = result.largest_gaps.iloc[0]
    assert gap["seconds"] == 3600.0
    assert gap["start"] == pd.Timestamp("2020-02-01 00:00:20")
    assert gap["end"] == pd.Timestamp("2020-02-01 01:00:20")


def test_sampling_single_row_has_no_deltas(regular: pd.DataFrame) -> None:
    result = p.sampling(regular.head(1))

    assert result.delta_quantiles_s == {}
    assert result.modal_delta_s is None
    assert result.largest_gaps.empty


def test_analog_stats_describe_each_analog_sensor(make_frame: FrameFactory) -> None:
    df = make_frame(
        [(i * 10, f"2020-02-01 00:00:{i * 10:02d}", {"TP2": float(i)}) for i in range(5)]
    )

    result = p.analog_stats(df).set_index("sensor")

    assert list(result.index) == list(schema.ANALOG_SENSORS)
    assert result.loc["TP2", "mean"] == 2.0
    assert result.loc["TP2", "max"] == 4.0
    assert result.loc["TP3", "std"] == 0.0


def test_digital_stats_counts_values_and_on_share(make_frame: FrameFactory) -> None:
    df = make_frame(
        [
            (0, "2020-02-01 00:00:00", {"COMP": 0.0}),
            (10, "2020-02-01 00:00:10", {"COMP": 1.0}),
            (20, "2020-02-01 00:00:20", {"COMP": 0.5}),
            (30, "2020-02-01 00:00:30", {"COMP": math.nan}),
        ]
    )

    comp = p.digital_stats(df).set_index("sensor").loc["COMP"]

    assert (comp["zeros"], comp["ones"], comp["other"], comp["missing"]) == (1, 1, 1, 1)
    assert math.isclose(comp.to_dict()["share_on"], 100 / 3)


def test_outliers_counts_iqr_and_negative_values(make_frame: FrameFactory) -> None:
    values = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 100.0, -50.0]
    df = make_frame(
        [(i * 10, f"2020-02-01 00:00:{i * 5:02d}", {"TP2": v}) for i, v in enumerate(values)]
    )

    tp2 = p.outliers(df).set_index("sensor").loc["TP2"]

    assert tp2["outside_iqr"] == 2
    assert tp2["percent"] == 20.0
    assert tp2["negative"] == 1


def test_profile_composes_every_section(regular: pd.DataFrame) -> None:
    result = p.profile(regular)

    assert result.overview.rows == 4
    assert len(result.digital_stats) == len(schema.DIGITAL_SENSORS)
    assert len(result.outliers) == len(schema.ANALOG_SENSORS)

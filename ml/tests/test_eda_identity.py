from __future__ import annotations

from typing import TYPE_CHECKING

import pandas as pd
from iip_core import events
from iip_dataset import schema
from iip_ml.eda import identity as idn

if TYPE_CHECKING:
    from conftest import FrameFactory


def test_regular_frame_is_g0_with_distinct_ids(regular: pd.DataFrame) -> None:
    m = idn.measure(regular)

    assert m.case == "G0"
    assert m.literal == idn.LiteralFormat(4, 0)
    assert m.literal_groups.count == 0 and m.literal_groups.largest == 0
    assert m.literal_groups.details.empty
    assert m.parsed_groups.count == 0
    assert m.ids.rows == m.ids.distinct == 4
    assert m.ids.first_id == events.event_id(events.DEFAULT_MACHINE_ID, "2020-02-01 00:00:00")
    assert m.ids.last_timestamp == "2020-02-01 00:00:30"


def test_literal_format_counts_non_canonical_rows(regular: pd.DataFrame) -> None:
    df = regular.copy()
    df.loc[1, schema.TIMESTAMP_COLUMN] = "2020-02-01T00:00:10"
    df.loc[2, schema.TIMESTAMP_COLUMN] = "2020-02-01 00:00:20.5"

    assert idn.literal_format(df) == idn.LiteralFormat(2, 2)


def test_identical_adjacent_copies_are_g1(make_frame: FrameFactory) -> None:
    df = make_frame(
        [
            (0, "2020-02-01 00:00:00", {}),
            (10, "2020-02-01 00:00:10", {"TP2": 2.0}),
            (20, "2020-02-01 00:00:10", {"TP2": 2.0}),
            (30, "2020-02-01 00:00:20", {}),
        ]
    )

    groups = idn.same_timestamp_groups(df, schema.TIMESTAMP_COLUMN)

    assert groups.count == 1 and groups.largest == 2
    assert groups.details.to_dict("records") == [
        {"key": "2020-02-01 00:00:10", "rows": 2, "identical": True, "adjacent": True}
    ]
    assert idn.classify(groups) == "G1"


def test_differing_or_separated_copies_need_review(make_frame: FrameFactory) -> None:
    differing = make_frame(
        [
            (0, "2020-02-01 00:00:10", {"TP2": 1.0}),
            (10, "2020-02-01 00:00:10", {"TP2": 9.0}),
        ]
    )
    separated = make_frame(
        [
            (0, "2020-02-01 00:00:10", {}),
            (10, "2020-02-01 00:00:20", {}),
            (20, "2020-02-01 00:00:10", {}),
        ]
    )

    d = idn.same_timestamp_groups(differing, schema.TIMESTAMP_COLUMN)
    s = idn.same_timestamp_groups(separated, schema.TIMESTAMP_COLUMN)

    assert d.details["identical"].tolist() == [False]
    assert s.details["adjacent"].tolist() == [False]
    assert idn.classify(d) == idn.classify(s) == "G2 or G3"


def test_dst_window_lists_long_steps(make_frame: FrameFactory) -> None:
    df = make_frame(
        [
            (0, "2020-03-28 23:59:50", {}),
            (10, "2020-03-29 00:00:00", {}),
            (20, "2020-03-29 00:59:50", {}),
            (30, "2020-03-29 02:00:00", {}),
            (40, "2020-03-29 02:00:10", {}),
            (50, "2020-03-29 05:00:00", {}),
        ]
    )

    dst = idn.dst_window(df)

    assert dst.rows == 4
    assert dst.largest_step_s == 3610.0
    assert dst.long_steps.to_dict("records") == [
        {
            "previous": pd.Timestamp("2020-03-29 00:00:00"),
            "timestamp": pd.Timestamp("2020-03-29 00:59:50"),
            "seconds": 3590.0,
        },
        {
            "previous": pd.Timestamp("2020-03-29 00:59:50"),
            "timestamp": pd.Timestamp("2020-03-29 02:00:00"),
            "seconds": 3610.0,
        },
    ]


def test_dst_window_without_rows(regular: pd.DataFrame) -> None:
    dst = idn.dst_window(regular)
    assert dst.rows == 0 and dst.largest_step_s is None and dst.long_steps.empty


def test_report_sections_and_values(regular: pd.DataFrame) -> None:
    text = idn.render_identity_report(
        idn.measure(regular), source="data/raw/metropt3.parquet", csv_sha256="ab" * 32
    )

    assert text.startswith("# MetroPT-3 event identity evidence\n")
    assert f"`{idn.COMMAND}`" in text
    assert "CSV SHA-256: `" + "ab" * 32 + "`" in text
    for heading in (
        "## Case",
        "## Timestamp literals",
        "## Ordering",
        "## Same-timestamp groups",
        "## Daylight-saving date",
        "## Event IDs",
    ):
        assert heading in text
    assert "Measured case: **G0**." in text
    assert "On the literal string: **0** groups, largest 0 rows." in text
    assert "| 4 | 4 |" in text
    first = events.event_id(events.DEFAULT_MACHINE_ID, "2020-02-01 00:00:00")
    assert f"| first | 2020-02-01 00:00:00 | `{first}` |" in text
    assert text.endswith("\n") and not text.endswith("\n\n")

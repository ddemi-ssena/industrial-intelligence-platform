from __future__ import annotations

from typing import TYPE_CHECKING

import pandas as pd
from iip_ml.eda import timeseries as t
from iip_ml.eda.timeseries_report import (
    COMMAND,
    TimeseriesAnalysis,
    render_timeseries_report,
)

if TYPE_CHECKING:
    from conftest import FrameFactory


def _intervals() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "row": [1, 2],
            "source_nr": ["#1", "#1"],
            "start": pd.to_datetime(["2020-02-01 00:00:00", "2020-03-01 00:00:00"]),
            "end": pd.to_datetime(["2020-02-01 00:00:20", "2020-03-01 01:00:00"]),
            "failure": ["Air leak", "Air Leak"],
            "severity": ["High stress", "High stress"],
            "report": ["", "Maintenance on 30Apr at 12:00"],
        }
    )


def _render(df: pd.DataFrame) -> str:
    intervals = _intervals()
    analysis = TimeseriesAnalysis(
        intervals=intervals,
        coverage=t.window_coverage(df, intervals),
        labels=t.label_share(df, intervals),
        summaries=t.window_summaries(df, intervals),
        correlations=t.correlations(df),
    )
    return render_timeseries_report(
        analysis,
        source="data/raw/metropt3.parquet",
        reference="data/reference/failure_intervals.csv",
        csv_sha256="ab" * 32,
        figures=["timeseries_analog.png", "correlation.png"],
    )


def test_report_header_sections_and_rows(make_frame: FrameFactory) -> None:
    df = make_frame(
        [
            (0, "2020-02-01 00:00:00", {"TP2": 1.0, "COMP": 1.0}),
            (10, "2020-02-01 00:00:10", {"TP2": 2.0, "COMP": 0.0}),
            (20, "2020-02-01 00:00:20", {"TP2": 3.0, "COMP": 1.0}),
            (30, "2020-02-01 00:00:30", {"TP2": 9.0, "COMP": 0.0}),
        ]
    )

    text = _render(df)

    assert text.startswith("# MetroPT-3 time series and failure records\n")
    assert f"`{COMMAND}`" in text
    assert "CSV SHA-256: `" + "ab" * 32 + "`" in text
    for heading in (
        "## Failure records",
        "## Window coverage",
        "## Label share",
        "## Window summaries",
        "## Correlations",
        "## Figures",
    ):
        assert heading in text
    assert (
        "| 2 | #1 | 2020-03-01 00:00:00 | 2020-03-01 01:00:00 | Air Leak | High stress "
        "| Maintenance on 30Apr at 12:00 |" in text
    )
    assert (
        "| 1 | #1 | 2020-02-01 00:00:00 | 2020-02-01 00:00:20 | Air leak | High stress | - |"
        in text
    )
    # row 1 window holds 3 of 2 expected rows (inclusive bounds); row 2 holds none.
    assert "| 1 | 0.01 | 3 | 2 | 150.000 % | 0.00 |" in text
    assert "| 2 | 1.00 | 0 | 360 | 0.000 % | 0.00 |" in text
    assert "| 3 | 1 | 75.000 % |" in text
    assert "| TP2 | median | 9 | 2 | - |" in text
    assert "![correlation.png](figures/correlation.png)" in text
    assert text.endswith("\n") and not text.endswith("\n\n")
    assert _render(df) == text

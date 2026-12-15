from __future__ import annotations

import math
from typing import TYPE_CHECKING

import pandas as pd
from iip_ml.eda.profile import profile
from iip_ml.eda.report import COMMAND, render_report

if TYPE_CHECKING:
    from conftest import FrameFactory


def _render(df: pd.DataFrame) -> str:
    return render_report(
        profile(df), source="data/raw/metropt3.parquet", csv_sha256="ab" * 32, figures=["a.png"]
    )


def test_report_header_and_sections(regular: pd.DataFrame) -> None:
    text = _render(regular)

    assert text.startswith("# MetroPT-3 data profile\n")
    assert f"`{COMMAND}`" in text
    assert "CSV SHA-256: `" + "ab" * 32 + "`" in text
    for heading in (
        "## Overview",
        "## Columns",
        "## Missing values",
        "## Duplicates",
        "## Ordering",
        "## Sampling interval",
        "## Analog sensors",
        "## Digital sensors",
        "## Outliers (1.5 x IQR)",
        "## Figures",
    ):
        assert heading in text
    assert "![a.png](figures/a.png)" in text


def test_report_rows_carry_units_and_values(regular: pd.DataFrame) -> None:
    text = _render(regular)

    assert "| 4 | 18 | 2020-02-01 00:00:00 | 2020-02-01 00:00:30 |" in text
    assert "| Oil_temperature (°C) | 4 | 1 | 0 | 1 | 1 | 1 | 1 | 1 |" in text
    assert "| COMP | 0 | 4 | 0 | 0 | 100.000 % |" in text
    assert "No missing values in any column." in text
    assert "Most common step between consecutive rows: **10 s** (100.000 % of steps)." in text


def test_report_lists_missing_columns(make_frame: FrameFactory) -> None:
    df = make_frame(
        [
            (0, "2020-02-01 00:00:00", {"TP2": math.nan}),
            (10, "2020-02-01 00:00:10", {}),
        ]
    )

    assert "| TP2 | 1 | 50.000 % |" in _render(df)


def test_report_is_deterministic(regular: pd.DataFrame) -> None:
    assert _render(regular) == _render(regular)

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import pandas as pd
from iip_ml.eda import figures, timeseries

if TYPE_CHECKING:
    from conftest import FrameFactory

PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"


def test_figures_are_written_as_png(tmp_path: Path, make_frame: FrameFactory) -> None:
    df = make_frame(
        [
            (i * 10, f"2020-02-01 00:00:{i * 10:02d}", {"TP2": float(i), "COMP": 0.0})
            for i in range(5)
        ]
    )
    analog = tmp_path / "figs" / figures.ANALOG_FIGURE
    digital = tmp_path / "figs" / figures.DIGITAL_FIGURE

    figures.write_analog_distributions(df, analog)
    figures.write_digital_on_share(df, digital)

    for path in (analog, digital):
        assert path.read_bytes().startswith(PNG_SIGNATURE)
        assert path.stat().st_size > 1000


def test_timeseries_figures_are_written_as_png(tmp_path: Path, make_frame: FrameFactory) -> None:
    times = [
        "2020-02-01 00:00:00",
        "2020-02-01 00:30:00",
        "2020-02-01 05:00:00",
        "2020-02-01 05:10:00",
    ]
    df = make_frame([(i * 10, ts, {"TP2": float(i), "TP3": 2.0 - i}) for i, ts in enumerate(times)])
    interval = pd.DataFrame(
        {
            "row": [1],
            "start": [pd.Timestamp("2020-02-01 00:10:00")],
            "end": [pd.Timestamp("2020-02-01 01:00:00")],
        }
    )
    paths = [
        tmp_path / figures.TIMESERIES_FIGURE,
        tmp_path / figures.failure_window_figure(1),
        tmp_path / figures.CORRELATION_FIGURE,
    ]

    figures.write_timeseries_analog(timeseries.hourly(df), interval, paths[0])
    figures.write_failure_window(df, interval, paths[1])
    figures.write_correlation(timeseries.correlations(df), paths[2])

    for path in paths:
        assert path.read_bytes().startswith(PNG_SIGNATURE)
        assert path.stat().st_size > 1000

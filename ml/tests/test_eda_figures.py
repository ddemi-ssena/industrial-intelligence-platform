from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from iip_ml.eda import figures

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

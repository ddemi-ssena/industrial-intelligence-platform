from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
from iip_ml import evaluation as ev
from iip_ml.baseline import to_datetime64
from iip_ml.baseline_report import FailureWindow
from iip_ml.evaluation_report import (
    DAILY_FIGURE,
    DISTRIBUTION_FIGURE,
    conclusions,
    render_evaluation_report,
    write_daily_flags,
    write_score_distributions,
)

T0 = datetime(2020, 4, 1)
WINDOW = FailureWindow(1, T0 + timedelta(days=10), T0 + timedelta(days=10, hours=6))


def _readings(winner: str) -> ev.Readings:
    """Two weeks of hourly readings: training the first day; `winner` has no clean flags."""
    n = 24 * 14
    ts = np.array([to_datetime64(T0 + timedelta(hours=h)) for h in range(n)])
    training = np.arange(n) < 24
    inside = (ts >= to_datetime64(WINDOW.start)) & (ts <= to_datetime64(WINDOW.end))
    rng = np.random.default_rng(0)
    flagged = {}
    for model in ev.MODELS:
        flags = inside.copy()
        if model != winner:
            flags[30:33] = True  # day 2: clean holdout
        flagged[model] = flags
    return ev.Readings(
        timestamps=ts,
        training=training,
        steady=np.ones(n, bool),
        comp=np.where(np.arange(n) % 5 == 0, 0.0, 1.0),
        scores={m: rng.random(n) + 1.0 for m in ev.MODELS},
        flagged=flagged,
    )


def test_caveats_come_first_and_every_section_is_there() -> None:
    text = render_evaluation_report(ev.evaluate(_readings(ev.ISOLATION_FOREST), [WINDOW]))
    assert text.index("## Read this first") < text.index("## Conclusions")
    assert "selected on these holdout windows" in text and "Only 1 documented events" in text
    for heading in ("Anomaly distribution", "False-positive risk", "Failure periods",
                    "Consistency between models"):  # fmt: skip
        assert f"## {heading}" in text
    assert f"figures/{DAILY_FIGURE}" in text and f"figures/{DISTRIBUTION_FIGURE}" in text
    assert "| Isolation Forest (champion) | 1 | yes |" in text


def test_conclusions_follow_the_numbers() -> None:
    for winner, name in ((ev.ISOLATION_FOREST, "Isolation Forest"), (ev.LOF, "LOF")):
        lines = conclusions(ev.evaluate(_readings(winner), [WINDOW]))
        assert lines[0].startswith(f"{name}") and "lowest clean false-positive rate" in lines[0]
        assert "0.000 %" in lines[0]
        assert all("detected 1 of 1 windows" in line for line in lines[1:])


def test_the_render_is_stable() -> None:
    evaluation = ev.evaluate(_readings(ev.LOF), [WINDOW])
    assert render_evaluation_report(evaluation) == render_evaluation_report(evaluation)


def test_the_figures_are_written(tmp_path: Path) -> None:
    r = _readings(ev.LOF)
    write_daily_flags(r, [WINDOW], tmp_path / DAILY_FIGURE)
    write_score_distributions(r, tmp_path / DISTRIBUTION_FIGURE)
    for name in (DAILY_FIGURE, DISTRIBUTION_FIGURE):
        assert (tmp_path / name).read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"

from datetime import UTC, datetime, timedelta

import numpy as np
from iip_core.features import FEATURE_NAMES
from iip_ml.baseline import Baseline, StateBaseline, to_datetime64
from iip_ml.baseline_report import (
    BaselineSummary,
    FailureWindow,
    RateRow,
    render_baseline_report,
    seconds_since_switch,
    state_name,
    summarize,
)

BOUNDARY = datetime(2020, 4, 11, tzinfo=UTC)
MODEL = Baseline(
    states=(
        StateBaseline(
            comp=0.0,
            training_rows=1234,
            features=("tp2_mean_60s", "tp3_mean_60s"),
            median=(8.123456789, 0.5),
            scale=(1.4826, 0.0123456789),
            excluded={"h1_lag_1": "zero MAD"},
        ),
        StateBaseline(
            comp=1.0,
            training_rows=5,
            features=("tp2_mean_60s",),
            median=(0.01,),
            scale=(0.002,),
            excluded={},
        ),
    ),
    quantile=0.995,
    threshold=12.3456789,
)
TP2 = FEATURE_NAMES.index("tp2_mean_60s")
TP3 = FEATURE_NAMES.index("tp3_mean_60s")


def _summary() -> BaselineSummary:
    times = [
        datetime(2020, 4, 1),  # training
        datetime(2020, 4, 10, 23, 59, 50),  # training, last
        datetime(2020, 4, 11),  # holdout, run-up of window 1
        datetime(2020, 4, 18, 12),  # inside window 1
        datetime(2020, 4, 18, 23, 59),  # inside window 1 (end inclusive)
        datetime(2020, 5, 1),  # rest
        datetime(2020, 5, 2),  # rest, no score
    ]
    timestamps = np.array([to_datetime64(t) for t in times])
    training = timestamps < to_datetime64(BOUNDARY)
    scores = np.array([1.0, 20.0, 15.0, 30.0, 2.0, 13.0, np.nan])
    top = np.array([TP2, TP2, TP3, TP3, TP2, TP2, -1])
    flagged = scores > MODEL.threshold
    windows = [FailureWindow(1, datetime(2020, 4, 18), datetime(2020, 4, 18, 23, 59))]
    return summarize(
        source="data/raw/metropt3.parquet",
        reference="data/reference/failure_intervals.csv",
        timestamps=timestamps,
        training=training,
        boundary=BOUNDARY,
        baseline=MODEL,
        scores=scores,
        top=top,
        flagged=flagged,
        comp=np.array([0.0, 1.0, 0.0, 0.0, 1.0, 0.0, 0.0]),
        windows=windows,
    )


def test_summary_groups_and_counts() -> None:
    summary = _summary()
    assert summary.train_rows == 2
    assert summary.holdout_rows == 5
    assert summary.train_range == (
        datetime(2020, 4, 1),
        datetime(2020, 4, 10, 23, 59, 50),
    )
    assert summary.rates == [
        RateRow("training", 2, 1, 0),
        RateRow("holdout, all", 5, 3, 1),
        RateRow("training, running (comp 0)", 1, 0, 0),
        RateRow("holdout, running (comp 0)", 4, 3, 1),
        RateRow("training, idle (comp 1)", 1, 1, 0),
        RateRow("holdout, idle (comp 1)", 1, 0, 0),
        RateRow("holdout, inside window 1", 2, 1, 0),
        RateRow("holdout, 7 days before window 1", 1, 1, 0),
        RateRow("holdout, rest", 2, 1, 1),
    ]
    # Flagged holdout readings: tp3 twice (15, 30), tp2 once (13).
    assert summary.top_features == [("tp3_mean_60s", 2), ("tp2_mean_60s", 1)]
    # comp changes at rows 1, 2, 4, 5; flagged rows 1, 2, 3, 5 are all within 300 s of one
    # except row 3 (12 h after row 2's switch).
    assert summary.flagged_total == 4
    assert summary.flagged_near_switch == 3
    assert summary.near_switch_readings == 5


def test_seconds_since_switch() -> None:
    base = datetime(2020, 4, 1)
    stamps = np.array([to_datetime64(base + timedelta(seconds=s)) for s in (0, 10, 20, 400, 410)])
    comp = np.array([1.0, 1.0, 0.0, 0.0, 1.0])
    assert seconds_since_switch(stamps, comp).tolist() == [0.0, 10.0, 0.0, 380.0, 0.0]
    assert seconds_since_switch(np.array([], dtype="datetime64[ns]"), np.zeros(0)).size == 0


def test_runup_leaves_out_readings_inside_another_window() -> None:
    windows = [
        FailureWindow(2, datetime(2020, 5, 29, 23, 30), datetime(2020, 5, 30, 6)),
        FailureWindow(3, datetime(2020, 6, 5, 10), datetime(2020, 6, 7, 14, 30)),
    ]
    timestamps = np.array(
        [to_datetime64(datetime(2020, 5, 30, 1)), to_datetime64(datetime(2020, 6, 1))]
    )
    summary = summarize(
        source="s",
        reference="r",
        timestamps=timestamps,
        training=np.zeros(2, dtype=bool),
        boundary=BOUNDARY,
        baseline=MODEL,
        scores=np.array([1.0, 1.0]),
        top=np.array([TP2, TP2]),
        flagged=np.zeros(2, dtype=bool),
        comp=np.zeros(2),
        windows=windows,
    )
    by_label = {r.label: r.readings for r in summary.rates}
    assert by_label["holdout, inside window 2"] == 1
    assert by_label["holdout, 7 days before window 3"] == 1  # only the 1 June reading
    assert by_label["holdout, rest"] == 0


def test_report_renders_the_numbers_with_fixed_formats() -> None:
    text = render_baseline_report(_summary())

    assert text.startswith("# Statistical baseline detector\n")
    assert "Boundary: **2020-04-11 00:00:00**" in text
    assert "| training | 2 | 2020-04-01 00:00:00 to 2020-04-10 23:59:50 |" in text
    assert "the 99.5th percentile of the training scores, **12.3457**" in text
    assert "| `tp2_mean_60s` | 8.12346 | 1.4826 |" in text
    assert "| `tp3_mean_60s` | 0.5 | 0.0123457 |" in text
    assert "| `h1_lag_1` | zero MAD |" in text
    assert "### Running (comp 0)\n\nFitted on 1,234 training readings." in text
    assert "### Idle (comp 1)\n\nFitted on 5 training readings." in text
    assert "| `tp2_mean_60s` | 0.01 | 0.002 |" in text
    assert "| holdout, running (comp 0) | 4 | 3 | 75.000 % | 1 |" in text
    assert "| holdout, all | 5 | 3 | 60.000 % | 1 |" in text
    assert "| holdout, inside window 1 | 2 | 1 | 50.000 % | 0 |" in text
    assert "| `tp3_mean_60s` | 2 |" in text
    assert "about 0.5 % of training readings" in text
    assert "3 of 4 flagged readings (75.000 %) are within 300 s of a change of `comp`" in text
    assert "against 71.429 % of all readings" in text
    assert text.endswith("\n")
    assert render_baseline_report(_summary()) == text


def test_report_with_no_flagged_holdout_and_an_empty_group() -> None:
    summary = summarize(
        source="s",
        reference="r",
        timestamps=np.array([to_datetime64(BOUNDARY + timedelta(days=1))]),
        training=np.zeros(1, dtype=bool),
        boundary=BOUNDARY,
        baseline=MODEL,
        scores=np.array([1.0]),
        top=np.array([TP2]),
        flagged=np.zeros(1, dtype=bool),
        comp=np.zeros(1),
        windows=[FailureWindow(1, datetime(2020, 4, 18), datetime(2020, 4, 19))],
    )
    text = render_baseline_report(summary)
    assert "No holdout reading is flagged." in text
    assert "| training | 0 | - |" in text
    assert "| training | 0 | 0 | - | 0 |" in text


def test_state_names() -> None:
    assert state_name(0.0) == "running (comp 0)"
    assert state_name(1.0) == "idle (comp 1)"
    assert state_name(0.5) == "comp 0.5"

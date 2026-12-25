"""Evaluation computations on small hand-made readings."""

from datetime import UTC, datetime, timedelta

import numpy as np
import pandas as pd
import pytest
from iip_ml import evaluation as ev
from iip_ml.baseline import to_datetime64
from iip_ml.baseline_report import FailureWindow

T0 = datetime(2020, 6, 1)


def _times(seconds: list[float]) -> np.ndarray:
    return np.array([to_datetime64(T0 + timedelta(seconds=s)) for s in seconds])


def _readings(
    seconds: list[float],
    flags: dict[str, list[bool]],
    *,
    training: list[bool] | None = None,
    scores: dict[str, list[float]] | None = None,
    comp: list[float] | None = None,
) -> ev.Readings:
    n = len(seconds)
    return ev.Readings(
        timestamps=_times(seconds),
        training=np.array(training or [False] * n),
        steady=np.ones(n, bool),
        comp=np.array(comp or [1.0] * n),
        scores={m: np.array((scores or {}).get(m, [1.0] * n), dtype=float) for m in ev.MODELS},
        flagged={m: np.array(flags.get(m, [False] * n)) for m in ev.MODELS},
    )


def test_episodes_merge_flags_at_most_300_s_apart() -> None:
    ts = _times([0, 300, 610, 620])
    found = ev.episodes(ts, np.array([True, True, True, True]))
    assert [(e.readings, e.seconds) for e in found] == [(2, 300.0), (2, 10.0)]
    assert ev.episodes(ts, np.zeros(4, bool)) == []


def test_lead_time_sign_detection_and_lift() -> None:
    day = 86_400.0
    window = FailureWindow(1, T0 + timedelta(days=10), T0 + timedelta(days=10, hours=2))
    seconds = [0.0, 3 * day, 8 * day, 10 * day + 60, 10 * day + 120]
    before = _readings(seconds, {ev.BASELINE: [False, False, True, False, True]})
    (result,) = ev.window_results(before, ev.BASELINE, [window], clean_rate=0.25)
    assert result.lead_seconds == -2 * day and result.detected
    assert result.runup.rate == 0.5 and result.lift == 2.0  # day 3 is the run-up's first instant
    inside = _readings(seconds, {ev.BASELINE: [False, False, False, True, False]})
    (result,) = ev.window_results(inside, ev.BASELINE, [window], clean_rate=0.0)
    assert result.lead_seconds == 60.0 and result.lift is None
    none = _readings(seconds, {})
    (result,) = ev.window_results(none, ev.BASELINE, [window], clean_rate=None)
    assert result.lead_seconds is None and not result.detected
    assert ev.lead_text(None) == "none" and ev.lead_text(-2 * day - 3660) == "-2d 1h 1m"


def test_flags_in_training_never_count_for_the_holdout() -> None:
    day = 86_400.0
    window = FailureWindow(1, T0 + timedelta(days=1), T0 + timedelta(days=1, hours=1))
    r = _readings([day + 60, day + 120], {ev.LOF: [True, False]}, training=[True, False])
    (result,) = ev.window_results(r, ev.LOF, [window], clean_rate=0.1)
    assert not result.detected and result.lead_seconds is None
    assert ev.rate("holdout", r, ev.LOF, ~r.training).flagged == 0


def test_false_positives_use_the_clean_mask_and_count_switch_flags() -> None:
    r = _readings(
        [0, 10, 20, 1000, 1010],
        {ev.BASELINE: [False, True, False, True, True]},
        comp=[1.0, 0.0, 0.0, 0.0, 0.0],
    )
    clean = np.array([True, True, True, True, False])
    fp = ev.false_positives(r, ev.BASELINE, clean)
    assert fp.clean.flagged == 2 and fp.clean.scored == 4 and fp.episodes == 2
    assert fp.clean_days == 1 and fp.episodes_per_day == 2.0
    assert fp.holdout_flags == 3 and fp.near_switch_flags == 1  # 10 s after the switch


def test_agreement_jaccard_overlap_and_spearman() -> None:
    flags = {
        ev.BASELINE: [True, True, False, False],
        ev.ISOLATION_FOREST: [True, False, True, False],
        ev.LOF: [False, False, False, False],
    }
    scores = {ev.BASELINE: [1.0, 2.0, 3.0, 4.0], ev.ISOLATION_FOREST: [10.0, 20.0, 30.0, 40.0]}
    pairs = {(a.a, a.b): a for a in ev.agreements(_readings([0, 10, 20, 30], flags, scores=scores))}
    pair = pairs[(ev.BASELINE, ev.ISOLATION_FOREST)]
    assert pair.jaccard == pytest.approx(1 / 3) and pair.a_in_b == 0.5 and pair.b_in_a == 0.5
    assert pair.spearman == pytest.approx(1.0)
    lof = pairs[(ev.BASELINE, ev.LOF)]
    assert lof.b_in_a is None and lof.spearman is None  # constant LOF scores: undefined


def test_undefined_rates_and_quantiles_are_none() -> None:
    assert ev.Rate("x", 0, 0).rate is None
    r = _readings([0, 10], {}, scores={ev.LOF: [np.nan, np.nan]})
    assert ev.distribution(r, ev.LOF).holdout_quantiles is None


def test_daily_rates_per_holdout_day() -> None:
    day = 86_400.0
    r = _readings(
        [0, 10, day, day + 10], {ev.LOF: [True, False, False, False]}, training=[False] * 4
    )
    days, rates = ev.daily_rates(r, ev.LOF)
    assert days.size == 2 and rates.tolist() == [0.5, 0.0]


def _frames(n: int, drop: str | None = None) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    ts = pd.date_range("2020-02-01", periods=n, freq="10s", tz="UTC")
    ids = [f"mp3-{i:032x}" for i in range(n)]
    baseline = pd.DataFrame(
        {"event_id": ids, "timestamp": ts, "split": ["train"] + ["holdout"] * (n - 1),
         "score": np.arange(n, dtype=float), "flagged": [False] * n}
    )  # fmt: skip
    rows = [
        {"event_id": i, "model": m, "score": float(k), "status": "scored", "is_anomaly": k == 1}
        for m in (ev.ISOLATION_FOREST, ev.LOF)
        for k, i in enumerate(ids)
        if not (m == drop and k == 0)
    ]
    comp = pd.DataFrame({"timestamp": ts.tz_localize(None), "COMP": [0.0] * n})
    return baseline, pd.DataFrame(rows), comp


def test_align_joins_per_reading() -> None:
    baseline, anomaly, comp = _frames(3)
    r = ev.align(baseline.iloc[::-1], anomaly, comp)
    assert r.training.tolist() == [True, False, False]
    assert r.flagged[ev.LOF].tolist() == [False, True, False]
    assert r.scores[ev.BASELINE].tolist() == [0.0, 1.0, 2.0] and r.steady.all()
    assert r.timestamps[0] == np.datetime64(datetime(2020, 2, 1, tzinfo=UTC).replace(tzinfo=None))


def test_align_rejects_score_files_that_disagree() -> None:
    baseline, anomaly, comp = _frames(3, drop=ev.LOF)
    with pytest.raises(ValueError, match=r"baseline has 3 readings, lof has 2"):
        ev.align(baseline, anomaly, comp)
    baseline, anomaly, comp = _frames(3)
    with pytest.raises(ValueError, match=r"raw Parquet has 2 readings"):
        ev.align(baseline, anomaly, comp.iloc[:2])

import math
from datetime import UTC, datetime, timedelta

import numpy as np
import pytest
from iip_core import events as ev
from iip_core.features import ANALOG_FEATURES, FEATURE_NAMES, compute_features
from iip_ml import baseline as bl

T0 = datetime(2020, 2, 1, tzinfo=UTC)
WIDTH = len(FEATURE_NAMES)


def _event(seconds: float, tp2: float = 1.0) -> ev.SensorEvent:
    values = dict(zip(ev.ANALOG_SENSORS, [tp2] + [2.0] * 6, strict=True))
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 0.0))
    return ev.SensorEvent(
        event_id=f"m-{seconds}",
        machine_id="m",
        timestamp=T0 + timedelta(seconds=seconds),
        sensor_data=values,
    )


def _matrix(columns: dict[str, list[float]], rows: int) -> np.ndarray:
    """All-NaN matrix with the given feature columns filled; `comp` is 0.0 unless given."""
    values = np.full((rows, WIDTH), np.nan)
    values[:, FEATURE_NAMES.index("comp")] = 0.0
    for name, data in columns.items():
        values[:, FEATURE_NAMES.index(name)] = data
    return values


# --- split ---------------------------------------------------------------------------------


def test_boundary_is_one_buffer_before_the_earliest_start() -> None:
    starts = [datetime(2020, 6, 5, 10), datetime(2020, 4, 18), datetime(2020, 5, 29, 23, 30)]
    assert bl.split_boundary(starts) == datetime(2020, 4, 11, tzinfo=UTC)


def test_boundary_needs_a_failure_start() -> None:
    with pytest.raises(ValueError, match="no failure intervals"):
        bl.split_boundary([])


def test_a_reading_at_the_boundary_is_holdout() -> None:
    boundary = datetime(2020, 4, 11, tzinfo=UTC)
    stamps = np.array(
        [bl.to_datetime64(boundary - timedelta(seconds=10)), bl.to_datetime64(boundary)]
    )
    assert bl.is_training(stamps, boundary).tolist() == [True, False]


# --- feature matrix ------------------------------------------------------------------------


def test_matrix_matches_compute_features_row_by_row() -> None:
    events = [_event(s, tp2=v) for s, v in [(0, 1.0), (10, 3.0), (20, 2.0), (200, 5.0)]]
    matrix = bl.feature_matrix(iter(events))

    assert matrix.event_ids == [e.event_id for e in events]
    assert matrix.timestamps.tolist() == [
        np.datetime64(e.timestamp.replace(tzinfo=None), "ns").item() for e in events
    ]
    assert matrix.values.shape == (4, WIDTH)
    for row, (_, features) in enumerate(compute_features(events)):
        for column, name in enumerate(FEATURE_NAMES):
            expected = features[name]
            got = float(matrix.values[row, column])
            if expected is None:
                assert math.isnan(got), (row, name)
            else:
                assert got == expected, (row, name)
    # The first reading and the one after the 180 s gap have no lag.
    lag = FEATURE_NAMES.index("tp2_lag_1")
    assert math.isnan(matrix.values[0, lag])
    assert math.isnan(matrix.values[3, lag])
    assert matrix.values[1, lag] == 1.0


def test_matrix_grows_past_its_initial_capacity() -> None:
    matrix = bl.feature_matrix(_event(10 * i, tp2=float(i)) for i in range(2500))
    assert matrix.values.shape == (2500, WIDTH)
    assert matrix.values[2499, FEATURE_NAMES.index("tp2_lag_1")] == 2498.0


def test_empty_input_gives_an_empty_matrix() -> None:
    matrix = bl.feature_matrix([])
    assert matrix.event_ids == []
    assert matrix.values.shape == (0, WIDTH)


# --- fit, score, threshold -----------------------------------------------------------------

TP2 = FEATURE_NAMES.index("tp2_mean_60s")
TP3 = FEATURE_NAMES.index("tp3_mean_60s")


def _state(
    comp: float, features: tuple[str, ...], median: tuple[float, ...], scale: tuple[float, ...]
) -> bl.StateBaseline:
    return bl.StateBaseline(
        comp=comp, training_rows=1, features=features, median=median, scale=scale, excluded={}
    )


def test_fit_uses_median_and_scaled_mad() -> None:
    a = [1.0, 2.0, 3.0, 4.0, 100.0]  # median 3, |dev| 2,1,0,1,97 -> MAD 1
    b = [10.0, 10.0, 12.0, 14.0, 20.0]  # median 12, |dev| 2,2,0,2,8 -> MAD 2
    values = _matrix({"tp2_mean_60s": a, "tp3_mean_60s": b}, 5)
    model = bl.fit_baseline(values, np.ones(5, dtype=bool), quantile=0.5)

    (state,) = model.states
    assert state.comp == 0.0
    assert state.training_rows == 5
    assert state.features == ("tp2_mean_60s", "tp3_mean_60s")
    assert state.median == (3.0, 12.0)
    assert state.scale == pytest.approx((1.4826, 2.9652))
    # Training scores: max(|a-3|/1.4826, |b-12|/2.9652) per row.
    expected = [max(abs(x - 3) / 1.4826, abs(y - 12) / 2.9652) for x, y in zip(a, b, strict=True)]
    assert model.threshold == pytest.approx(float(np.quantile(expected, 0.5)))
    assert model.quantile == 0.5


def test_each_state_is_fitted_on_its_own_rows_and_scores_its_own_rows() -> None:
    # Running (comp 0) around 9, idle (comp 1) around 0.
    tp2 = [8.0, 9.0, 10.0, 0.0, 0.1, 0.3]
    comp = [0.0, 0.0, 0.0, 1.0, 1.0, 1.0]
    values = _matrix({"tp2_mean_60s": tp2, "comp": comp}, 6)
    model = bl.fit_baseline(values, np.ones(6, dtype=bool))

    running, idle = model.states
    assert (running.comp, running.training_rows, running.median) == (0.0, 3, (9.0,))
    assert running.scale == pytest.approx((1.4826,))
    assert (idle.comp, idle.training_rows, idle.median) == (1.0, 3, (0.1,))
    assert idle.scale == pytest.approx((0.1 * 1.4826,))

    # 9.0 is normal while running but far off while idle.
    probe = _matrix({"tp2_mean_60s": [9.0, 9.0], "comp": [0.0, 1.0]}, 2)
    scores, top = bl.score(model, probe)
    assert scores[0] == 0.0
    assert scores[1] == pytest.approx(8.9 / (0.1 * 1.4826))
    assert top.tolist() == [TP2, TP2]


def test_a_row_whose_state_was_not_fitted_has_no_score() -> None:
    model = bl.Baseline(
        states=(_state(0.0, ("tp2_mean_60s",), (0.0,), (1.0,)),), quantile=0.995, threshold=1.0
    )
    probe = _matrix({"tp2_mean_60s": [5.0, 5.0], "comp": [0.0, 1.0]}, 2)
    scores, top = bl.score(model, probe)
    assert scores[0] == 5.0
    assert math.isnan(scores[1])
    assert top.tolist() == [TP2, -1]
    assert bl.is_flagged(scores, model.threshold).tolist() == [True, False]


def test_fit_excludes_zero_mad_and_empty_features_per_state_and_ignores_digital() -> None:
    values = _matrix(
        {
            "tp2_mean_60s": [1.0, 2.0, 3.0, 1.0, 2.0, 3.0],
            "tp3_mean_60s": [5.0, 5.0, 9.0, 1.0, 2.0, 4.0],  # MAD 0 only while running
            "comp": [0.0, 0.0, 0.0, 1.0, 1.0, 1.0],
            "towers": [0.0, 1.0, 0.5, 0.0, 1.0, 0.5],  # digital: never scored
        },
        6,
    )
    running, idle = bl.fit_baseline(values, np.ones(6, dtype=bool)).states

    assert running.features == ("tp2_mean_60s",)
    assert running.excluded["tp3_mean_60s"] == bl.EXCLUDED_ZERO_MAD
    assert running.excluded["h1_mean_60s"] == bl.EXCLUDED_NO_VALUES
    assert idle.features == ("tp2_mean_60s", "tp3_mean_60s")
    for state in (running, idle):
        assert "towers" not in state.excluded
        assert set(state.excluded) | set(state.features) == set(ANALOG_FEATURES)


def test_fit_ignores_holdout_rows() -> None:
    mask = np.array([True, True, True, False, False])
    values = _matrix({"tp2_mean_60s": [1.0, 2.0, 4.0, 7.0, 8.0]}, 5)
    changed = values.copy()
    changed[3:, :] = 1e9  # also moves the holdout rows to an unseen comp value
    assert bl.fit_baseline(values, mask) == bl.fit_baseline(changed, mask)


def test_fit_needs_training_rows_and_a_usable_feature_per_state() -> None:
    values = _matrix({"tp2_mean_60s": [1.0, 2.0, 3.0]}, 3)
    with pytest.raises(ValueError, match="no readings"):
        bl.fit_baseline(values, np.zeros(3, dtype=bool))
    flat = _matrix({"tp2_mean_60s": [1.0, 2.0, 3.0, 4.0, 4.0], "comp": [0, 0, 0, 1, 1]}, 5)
    with pytest.raises(ValueError, match=r"comp=1: no analog feature has a non-zero MAD"):
        bl.fit_baseline(flat, np.ones(5, dtype=bool))


def test_score_is_the_max_z_ignoring_nan_with_ties_to_the_earlier_feature() -> None:
    model = bl.Baseline(
        states=(_state(0.0, ("tp2_mean_60s", "tp3_mean_60s"), (0.0, 0.0), (1.0, 2.0)),),
        quantile=0.995,
        threshold=3.0,
    )
    values = _matrix(
        {
            "tp2_mean_60s": [1.0, np.nan, 4.0, np.nan, -3.0],
            "tp3_mean_60s": [10.0, -6.0, 8.0, np.nan, 1.0],
        },
        5,
    )
    scores, top = bl.score(model, values)

    assert scores[:3].tolist() == [5.0, 3.0, 4.0]
    assert math.isnan(scores[3])
    assert scores[4] == 3.0
    # Row 2 ties at 4.0: the earlier feature wins.
    assert top.tolist() == [TP3, TP3, TP2, -1, TP2]
    # A score equal to the threshold is not flagged; NaN never is.
    assert bl.is_flagged(scores, model.threshold).tolist() == [True, False, True, False, False]


def test_score_works_across_chunks() -> None:
    rows = 250_001
    values = np.zeros((rows, WIDTH))
    values[:, TP2] = np.arange(rows, dtype=np.float64)
    model = bl.Baseline(
        states=(_state(0.0, ("tp2_mean_60s",), (0.0,), (2.0,)),), quantile=0.995, threshold=1.0
    )
    scores, _ = bl.score(model, values)
    assert scores[0] == 0.0
    assert scores[-1] == (rows - 1) / 2

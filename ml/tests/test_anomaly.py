"""Anomaly models on small synthetic matrices: steady rule, training-only fits, determinism,
the LOF cap and the champion rule."""

import math
from datetime import datetime, timedelta

import numpy as np
import pytest
from iip_core.features import COMP_AGE, FEATURE_NAMES
from iip_ml import anomaly as an
from iip_ml.anomaly_model import MISSING, SCORED, TRANSITION
from iip_ml.baseline import to_datetime64
from iip_ml.baseline_report import FailureWindow

N_INPUTS = len(an.MODEL_INPUTS)
T0 = datetime(2020, 2, 1)


def _normal(rows: int, seed: int = 1) -> np.ndarray:
    return np.random.default_rng(seed).normal(0.0, 1.0, size=(rows, N_INPUTS))


def _steady(rows: int) -> np.ndarray:
    return np.full(rows, 1000.0)


def test_model_inputs_drop_reservoirs_and_keep_digitals() -> None:
    assert N_INPUTS == 50
    assert not any(n.startswith("reservoirs_") for n in an.MODEL_INPUTS)
    assert COMP_AGE not in an.MODEL_INPUTS and "comp" in an.MODEL_INPUTS
    values = np.arange(len(FEATURE_NAMES), dtype=float)[None, :]
    x, age = an.model_inputs(values)
    assert x.shape == (1, 50) and age[0] == FEATURE_NAMES.index(COMP_AGE)


def test_fit_rows_are_steady_complete_training_rows() -> None:
    x = np.zeros((4, N_INPUTS))
    x[3, 0] = np.nan
    age = np.array([300.0, 299.0, 1000.0, 1000.0])
    training = np.array([True, True, False, True])
    assert an.fit_rows(x, age, training).tolist() == [True, False, False, False]


@pytest.mark.parametrize("family", an.FAMILIES)
def test_fits_ignore_holdout_and_transition_rows(family: str) -> None:
    x = _normal(400)
    training = np.r_[np.ones(300, bool), np.zeros(100, bool)]
    age = _steady(400)
    age[:50] = 10.0
    poisoned = x.copy()
    poisoned[:50] += 1000.0  # transitions in training
    poisoned[300:] -= 1000.0  # holdout
    clean, rows = an.fit_model(family, x, age, training)
    dirty, _ = an.fit_model(family, poisoned, age, training)
    assert rows == 250
    probe = _normal(20, seed=7)
    np.testing.assert_allclose(clean.raw_scores(probe), dirty.raw_scores(probe))
    assert clean.threshold == dirty.threshold


@pytest.mark.parametrize("family", an.FAMILIES)
def test_status_and_flags(family: str) -> None:
    model, _ = an.fit_model(family, _normal(500), _steady(500), np.ones(500, bool))
    x = np.vstack([_normal(4, seed=3), np.full((1, N_INPUTS), 50.0)])
    x[2, 5] = np.nan
    age = np.array([10.0, np.nan, 1000.0, 1000.0, 1000.0])
    scores, flagged, status = model.evaluate(x, age)
    assert status.tolist() == [TRANSITION, TRANSITION, MISSING, SCORED, SCORED]
    assert np.isnan(scores[:3]).all() and not flagged[:3].any()
    assert scores[4] > model.threshold and flagged[4]
    assert scores[4] > scores[3]


@pytest.mark.parametrize("family", an.FAMILIES)
def test_fitting_twice_gives_identical_scores(family: str) -> None:
    x, age, training = _normal(600), _steady(600), np.ones(600, bool)
    a, _ = an.fit_model(family, x, age, training, lof_cap=100)
    b, _ = an.fit_model(family, x, age, training, lof_cap=100)
    probe = _normal(30, seed=9)
    np.testing.assert_array_equal(a.raw_scores(probe), b.raw_scores(probe))
    assert a.threshold == b.threshold


def test_the_threshold_is_the_training_quantile() -> None:
    x, age, training = _normal(1000), _steady(1000), np.ones(1000, bool)
    model, _ = an.fit_model(an.ISOLATION_FOREST, x, age, training)
    assert model.threshold == pytest.approx(np.quantile(model.raw_scores(x), an.QUANTILE))


def test_the_lof_reference_set_is_capped_and_evenly_spaced() -> None:
    assert an.lof_subsample(120_000) == slice(None, None, 3)
    assert len(range(120_000)[an.lof_subsample(120_000)]) <= an.LOF_MAX_TRAIN
    assert an.lof_subsample(10) == slice(None, None, 1)
    model, _ = an.fit_model(an.LOF, _normal(600), _steady(600), np.ones(600, bool), lof_cap=100)
    assert model.estimator.n_samples_fit_ == 100  # type: ignore[attr-defined]


def test_too_few_training_rows_and_unknown_families_raise() -> None:
    with pytest.raises(ValueError, match="fewer than 2"):
        an.fit_model(an.LOF, _normal(5), np.zeros(5), np.ones(5, bool))
    with pytest.raises(ValueError, match="unknown model family"):
        an.fit_model("svm", _normal(5), _steady(5), np.ones(5, bool))
    with pytest.raises(ValueError, match="unknown model family"):
        an.hyperparameters("svm")


# --- champion selection


def _times(hours: int) -> np.ndarray:
    return np.array([to_datetime64(T0 + timedelta(hours=h)) for h in range(hours)])


def test_selection_metrics_count_windows_and_clean_readings() -> None:
    ts = _times(24 * 30)
    training = np.zeros(ts.size, bool)
    training[:24] = True
    window = FailureWindow(1, T0 + timedelta(days=20), T0 + timedelta(days=20, hours=5))
    missed = FailureWindow(2, T0 + timedelta(days=25), T0 + timedelta(days=25, hours=1))
    flagged = np.zeros(ts.size, bool)
    flagged[24 * 20 + 5] = True  # inside window 1, at its inclusive end
    flagged[24 * 15] = True  # in the 7 days before window 1: not clean, not a hit
    flagged[24 * 2] = True  # clean holdout: a false positive
    flagged[0] = True  # training: ignored
    status = np.full(ts.size, SCORED, dtype=object)
    result = an.selection_metrics("x", ts, training, flagged, status, [window, missed])
    clean = an.clean_holdout(ts, training, [window, missed])
    assert result.detected == (True, False) and result.event_recall == 0.5
    assert result.clean_flagged == 1 and result.clean_scored == int(clean.sum())
    assert not clean[24 * 15] and not clean[24 * 20 + 5] and clean[24 * 2] and not clean[0]


def _sel(family: str, recall: float, flagged: int, scored: int = 100) -> an.Selection:
    return an.Selection(family, (), recall, scored, flagged)


def test_the_champion_rule() -> None:
    lof, forest = an.LOF, an.ISOLATION_FOREST
    assert an.select_champion([_sel(forest, 0.5, 1), _sel(lof, 0.75, 9)]).family == lof
    assert an.select_champion([_sel(forest, 0.75, 9), _sel(lof, 0.75, 1)]).family == lof
    assert an.select_champion([_sel(lof, 0.75, 2), _sel(forest, 0.75, 2)]).family == forest
    assert an.select_champion([_sel(forest, 1, 0, scored=0), _sel(lof, 1, 5)]).family == lof
    assert math.isnan(_sel(lof, 1, 0, scored=0).false_positive_rate)
    with pytest.raises(ValueError):
        an.select_champion([])

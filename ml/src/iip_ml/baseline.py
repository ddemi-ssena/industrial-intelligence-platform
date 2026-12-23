"""Statistical baseline anomaly detector (feature 16).

Robust z-scores over the analog model features (`iip_core.features`), fitted on a chronological
training split that ends `TRAIN_BUFFER` before the earliest documented failure, so every failure
window and its run-up stay in the holdout (docs/reports/eda-report.md, leakage risks).

Parameters are fitted per compressor state, the reading's own `comp` value (0 = running,
1 = idle): one set fitted mostly on idle readings scores every switch-on in the thousands.
Per kept feature: `z = |x - median| / (MAD_SCALE * MAD)`, with median and MAD from training rows
of that state only. A reading's score is its largest z, and the feature that gave it is its top
feature. The
threshold is a quantile of the training scores. No randomness and no clock: refitting on the
same readings gives the same numbers.
"""

from array import array
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final

import numpy as np
import numpy.typing as npt
from iip_core.events import SensorEvent
from iip_core.features import ANALOG_FEATURES, FEATURE_NAMES, compute_features

TRAIN_BUFFER: Final = timedelta(days=7)
MAD_SCALE: Final = 1.4826
DEFAULT_QUANTILE: Final = 0.995
EXCLUDED_ZERO_MAD: Final = "zero MAD"
EXCLUDED_NO_VALUES: Final = "no training values"

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_CHUNK_ROWS: Final = 100_000
_COMP: Final = FEATURE_NAMES.index("comp")

Floats = npt.NDArray[np.float64]
Bools = npt.NDArray[np.bool_]
Ints = npt.NDArray[np.int64]
Datetimes = npt.NDArray[np.datetime64]


def _utc(value: datetime) -> datetime:
    """Naive times are on the sensor clock, treated as UTC (the EDA report's assumption)."""
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def split_boundary(failure_starts: Iterable[datetime]) -> datetime:
    """First holdout instant: `TRAIN_BUFFER` before the earliest failure start, aware UTC."""
    starts = [_utc(start) for start in failure_starts]
    if not starts:
        raise ValueError("no failure intervals: cannot place the training boundary")
    return min(starts) - TRAIN_BUFFER


def to_datetime64(value: datetime) -> np.datetime64:
    """An aware or naive (UTC) datetime as a naive UTC `datetime64[ns]`."""
    micros = (_utc(value) - _EPOCH) // timedelta(microseconds=1)
    return np.datetime64(micros * 1000, "ns")


def is_training(timestamps: Datetimes, boundary: datetime) -> Bools:
    """True for readings strictly before the boundary."""
    result: Bools = timestamps < to_datetime64(boundary)
    return result


@dataclass(frozen=True)
class FeatureMatrix:
    """One row per reading: `values` columns in `FEATURE_NAMES` order, NaN for `None`;
    `timestamps` are naive UTC `datetime64[ns]`."""

    event_ids: list[str]
    timestamps: Datetimes
    values: Floats


def feature_matrix(events: Iterable[SensorEvent]) -> FeatureMatrix:
    """Fold `compute_features` over the events into a matrix, keeping neither the events nor
    the feature dicts."""
    stamps = array("q")

    def tapped() -> Iterator[SensorEvent]:
        for event in events:
            stamps.append(((_utc(event.timestamp) - _EPOCH) // timedelta(microseconds=1)) * 1000)
            yield event

    width = len(FEATURE_NAMES)
    values: Floats = np.empty((1024, width), dtype=np.float64)
    ids: list[str] = []
    for event_id, features in compute_features(tapped()):
        row = len(ids)
        if row == values.shape[0]:
            values = np.resize(values, (row * 2, width))
        values[row] = [np.nan if (v := features[name]) is None else v for name in FEATURE_NAMES]
        ids.append(event_id)
    timestamps: Datetimes = np.frombuffer(stamps, dtype=np.int64).astype("datetime64[ns]")
    return FeatureMatrix(event_ids=ids, timestamps=timestamps, values=values[: len(ids)].copy())


@dataclass(frozen=True)
class StateBaseline:
    """Parameters for one compressor state (`comp` value): kept analog features in
    `FEATURE_NAMES` order with their training `median` and `scale` (`MAD_SCALE` * MAD), and the
    other analog features mapped to the reason they were left out."""

    comp: float
    training_rows: int
    features: tuple[str, ...]
    median: tuple[float, ...]
    scale: tuple[float, ...]
    excluded: dict[str, str]


@dataclass(frozen=True)
class Baseline:
    """The fitted detector: one `StateBaseline` per `comp` value seen in training, ascending,
    and one threshold over all training scores."""

    states: tuple[StateBaseline, ...]
    quantile: float
    threshold: float


def _fit_state(comp: float, train: Floats) -> StateBaseline:
    kept: list[str] = []
    medians: list[float] = []
    scales: list[float] = []
    excluded: dict[str, str] = {}
    for column, name in enumerate(ANALOG_FEATURES):
        data = train[:, column]
        data = data[~np.isnan(data)]
        if data.size == 0:
            excluded[name] = EXCLUDED_NO_VALUES
            continue
        median = float(np.median(data))
        mad = float(np.median(np.abs(data - median)))
        if mad == 0.0:
            excluded[name] = EXCLUDED_ZERO_MAD
            continue
        kept.append(name)
        medians.append(median)
        scales.append(MAD_SCALE * mad)
    if not kept:
        raise ValueError(f"comp={comp:g}: no analog feature has a non-zero MAD in training")
    return StateBaseline(
        comp=comp,
        training_rows=int(train.shape[0]),
        features=tuple(kept),
        median=tuple(medians),
        scale=tuple(scales),
        excluded=excluded,
    )


def _score(states: Sequence[StateBaseline], values: Floats) -> tuple[Floats, Ints]:
    """Max z per row with its state's parameters, and the `FEATURE_NAMES` index that gave it;
    NaN and -1 when every kept value is NaN or the row's state was not fitted."""
    n = values.shape[0]
    scores: Floats = np.full(n, np.nan)
    top: Ints = np.full(n, -1, dtype=np.int64)
    fitted = [
        (
            state.comp,
            np.array([FEATURE_NAMES.index(f) for f in state.features], dtype=np.int64),
            np.array(state.median),
            np.array(state.scale),
        )
        for state in states
    ]
    for start in range(0, n, _CHUNK_ROWS):
        chunk = values[start : start + _CHUNK_ROWS]
        for comp, columns, median, scale in fitted:
            rows = np.flatnonzero(chunk[:, _COMP] == comp)
            if rows.size == 0:
                continue
            z = np.abs(chunk[np.ix_(rows, columns)] - median) / scale
            missing = np.isnan(z)
            z[missing] = -np.inf
            best = np.argmax(z, axis=1)  # first maximum, so a tie picks the earlier feature
            empty = missing.all(axis=1)
            picked = z[np.arange(rows.size), best]
            scores[start + rows] = np.where(empty, np.nan, picked)
            top[start + rows] = np.where(empty, -1, columns[best])
    return scores, top


def fit_baseline(
    values: Floats, training_mask: Bools, quantile: float = DEFAULT_QUANTILE
) -> Baseline:
    """Fit each compressor state's median and scale, and the threshold, on training rows only."""
    train = values[training_mask]
    if train.shape[0] == 0:
        raise ValueError("the training split has no readings")
    comps = train[:, _COMP]
    states = tuple(
        _fit_state(float(comp), train[comps == comp]) for comp in np.unique(comps[~np.isnan(comps)])
    )
    train_scores, _ = _score(states, train)
    train_scores = train_scores[~np.isnan(train_scores)]
    if train_scores.size == 0:
        raise ValueError("no training reading has a score")
    return Baseline(
        states=states,
        quantile=quantile,
        threshold=float(np.quantile(train_scores, quantile)),
    )


def score(baseline: Baseline, values: Floats) -> tuple[Floats, Ints]:
    """Per row: the max robust z over its state's kept features, ignoring NaN, and the index in
    `FEATURE_NAMES` of the feature that gave it. NaN and -1 when every kept value is NaN or the
    row's `comp` value has no fitted state."""
    return _score(baseline.states, values)


def is_flagged(scores: Floats, threshold: float) -> Bools:
    """Strictly above the threshold; a NaN score is never flagged."""
    result: Bools = scores > threshold
    return result

"""Isolation Forest and LOF anomaly detectors and the champion rule (feature 17b).

Inputs are the feature rows of `iip_core.features`. Compressor switches are excluded rather
than modelled: a reading is *steady* when `comp_age_s` >= `STEADY_SECONDS`, the longest feature
window, so none of its lag or window features spans both compressor states. The baseline showed
that every flagged reading sat within that span of a switch (docs/reports/baseline.md). Models
are fitted on steady training rows only, and only steady readings can be flagged.

`MODEL_INPUTS` leaves out the `reservoirs_*` features: Reservoirs duplicates TP3
(docs/reports/eda-report.md, leakage risks), which would double its weight in a distance-based
model. `comp_age_s` is not an input.

The scaler, the estimators and the thresholds see training rows only. Holdout labels are used
only by `select_champion`, which the user chose: that makes the selection look at the evaluation
data, and feature 18 says so.
"""

import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final

import numpy as np
import numpy.typing as npt
from iip_core.features import ANALOG_FEATURES, COMP_AGE, DIGITAL_FEATURES, FEATURE_NAMES
from sklearn.ensemble import IsolationForest
from sklearn.neighbors import LocalOutlierFactor
from sklearn.preprocessing import RobustScaler

from iip_ml.anomaly_model import SCORED, AnomalyModel
from iip_ml.baseline import TRAIN_BUFFER, to_datetime64
from iip_ml.baseline_report import FailureWindow

DROPPED_SENSOR: Final = "Reservoirs"
MODEL_INPUTS: Final = (
    *(n for n in ANALOG_FEATURES if not n.startswith(f"{DROPPED_SENSOR.lower()}_")),
    *DIGITAL_FEATURES,
)
INPUT_COLUMNS: Final = tuple(FEATURE_NAMES.index(n) for n in MODEL_INPUTS)
AGE_COLUMN: Final = FEATURE_NAMES.index(COMP_AGE)
STEADY_SECONDS: Final = 300.0
QUANTILE: Final = 0.995
SEED: Final = 0
IF_TREES: Final = 200
LOF_NEIGHBORS: Final = 20
LOF_MAX_TRAIN: Final = 50_000

ISOLATION_FOREST: Final = "isolation_forest"
LOF: Final = "lof"
FAMILIES: Final = (ISOLATION_FOREST, LOF)

Floats = npt.NDArray[np.float64]
Bools = npt.NDArray[np.bool_]
Datetimes = npt.NDArray[np.datetime64]


def hyperparameters(family: str) -> dict[str, float | int]:
    """The fixed settings of one model family, as logged to MLflow."""
    if family == ISOLATION_FOREST:
        return {"n_estimators": IF_TREES, "random_state": SEED}
    if family == LOF:
        return {"n_neighbors": LOF_NEIGHBORS, "novelty": 1, "max_train_rows": LOF_MAX_TRAIN}
    raise ValueError(f"unknown model family {family!r}")


def model_inputs(values: Floats) -> tuple[Floats, Floats]:
    """Split a `FEATURE_NAMES` matrix into the `MODEL_INPUTS` columns and `comp_age_s`."""
    return values[:, INPUT_COLUMNS], values[:, AGE_COLUMN]


def fit_rows(x: Floats, age: Floats, training: Bools) -> Bools:
    """Training rows that are steady and have every input."""
    result: Bools = training & (age >= STEADY_SECONDS) & ~np.isnan(x).any(axis=1)
    return result


def lof_subsample(rows: int, cap: int = LOF_MAX_TRAIN) -> slice:
    """Every k-th row, the smallest k that keeps at most `cap` rows."""
    return slice(None, None, max(1, math.ceil(rows / cap)))


def fit_model(
    family: str, x: Floats, age: Floats, training: Bools, *, lof_cap: int = LOF_MAX_TRAIN
) -> tuple[AnomalyModel, int]:
    """Fit one family on steady, complete training rows; returns the model and the number of
    rows the scaler and threshold were fitted on."""
    train = x[fit_rows(x, age, training)]
    if train.shape[0] < 2:
        raise ValueError("fewer than 2 steady, complete training readings: cannot fit")
    scaler = RobustScaler().fit(train)
    scaled = scaler.transform(train)
    estimator: IsolationForest | LocalOutlierFactor
    if family == ISOLATION_FOREST:
        estimator = IsolationForest(n_estimators=IF_TREES, random_state=SEED).fit(scaled)
    elif family == LOF:
        reference = scaled[lof_subsample(scaled.shape[0], lof_cap)]
        neighbors = min(LOF_NEIGHBORS, reference.shape[0] - 1)
        estimator = LocalOutlierFactor(n_neighbors=neighbors, novelty=True).fit(reference)
    else:
        raise ValueError(f"unknown model family {family!r}")
    model = AnomalyModel(
        family=family,
        input_names=MODEL_INPUTS,
        scaler=scaler,
        estimator=estimator,
        threshold=math.inf,
        steady_seconds=STEADY_SECONDS,
    )
    model.threshold = float(np.quantile(model.raw_scores(train), QUANTILE))
    return model, int(train.shape[0])


@dataclass(frozen=True)
class Selection:
    """A model's champion metrics on the holdout split."""

    family: str
    detected: tuple[bool, ...]  # per failure window, in the given order
    event_recall: float
    clean_scored: int
    clean_flagged: int

    @property
    def false_positive_rate(self) -> float:
        """Flagged over scored clean readings; NaN when none was scored."""
        return self.clean_flagged / self.clean_scored if self.clean_scored else math.nan


def clean_holdout(
    timestamps: Datetimes, training: Bools, windows: Sequence[FailureWindow]
) -> Bools:
    """Holdout readings outside every window (`end` inclusive) and outside the `TRAIN_BUFFER`
    before each window start: the readings treated as normal."""
    clean = ~training
    for w in windows:
        clean &= (timestamps < to_datetime64(w.start - TRAIN_BUFFER)) | (
            timestamps > to_datetime64(w.end)
        )
    return clean


def selection_metrics(
    family: str,
    timestamps: Datetimes,
    training: Bools,
    flagged: Bools,
    status: npt.NDArray[np.object_],
    windows: Sequence[FailureWindow],
) -> Selection:
    """Event recall over the windows (a window counts when a holdout reading inside it is
    flagged) and the false-positive counts on clean holdout readings."""
    if not windows:
        raise ValueError("no failure windows: cannot select a champion")
    holdout = ~training
    detected = tuple(
        bool(
            (
                holdout
                & flagged
                & (timestamps >= to_datetime64(w.start))
                & (timestamps <= to_datetime64(w.end))
            ).any()
        )
        for w in windows
    )
    clean = clean_holdout(timestamps, training, windows)
    return Selection(
        family=family,
        detected=detected,
        event_recall=sum(detected) / len(windows),
        clean_scored=int((clean & (status == SCORED)).sum()),
        clean_flagged=int((clean & flagged).sum()),
    )


def select_champion(results: Sequence[Selection]) -> Selection:
    """Highest event recall, then lowest false-positive rate (NaN last), then Isolation
    Forest, which is simpler and faster to score."""
    if not results:
        raise ValueError("no models to select from")

    def key(s: Selection) -> tuple[float, float, bool]:
        fpr = s.false_positive_rate
        return (-s.event_recall, math.inf if math.isnan(fpr) else fpr, s.family != ISOLATION_FOREST)

    return min(results, key=key)

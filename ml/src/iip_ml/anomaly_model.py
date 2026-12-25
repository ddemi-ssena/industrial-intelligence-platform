"""The logged anomaly model (feature 17b): an MLflow pyfunc the online scorer loads by alias.

It holds a fitted `RobustScaler`, an unsupervised estimator (Isolation Forest or LOF), the
threshold and the input column order, and applies the compressor-switch rule itself. So
`predict` turns feature rows from `iip_core.features` straight into scores (docs/mlflow.md).
It imports only numpy, pandas, scikit-learn and mlflow, so loading it needs no project package:
it is logged with this file as its `code_paths`.

`predict` input: a DataFrame with every name in `input_names` plus `comp_age_s`; NaN or `None`
is missing. Output, same row order: `score` (float64, higher is more anomalous, NaN unless
scored), `is_anomaly` (bool) and `status`:

- `transition`: `comp_age_s` below `steady_seconds` or missing; the reading's lag and window
  features span both compressor states, so it is never scored;
- `missing`: steady, but some input is missing;
- `scored`: otherwise; `is_anomaly` when the score is strictly above `threshold`.
"""

from typing import Any, Final, Protocol

import numpy as np
import numpy.typing as npt
import pandas as pd
from mlflow.pyfunc.model import PythonModel
from sklearn.preprocessing import RobustScaler

COMP_AGE: Final = "comp_age_s"  # iip_core.features.COMP_AGE, repeated to stay import-free
SCORED: Final = "scored"
TRANSITION: Final = "transition"
MISSING: Final = "missing"
CHUNK_ROWS: Final = 100_000

Floats = npt.NDArray[np.float64]
Bools = npt.NDArray[np.bool_]
Strings = npt.NDArray[np.object_]


class Estimator(Protocol):
    def score_samples(self, x: Floats) -> Floats: ...


class AnomalyModel(PythonModel):
    """A fitted detector with its preprocessing, threshold and steady rule."""

    def __init__(
        self,
        *,
        family: str,
        input_names: tuple[str, ...],
        scaler: RobustScaler,
        estimator: Estimator,
        threshold: float,
        steady_seconds: float,
    ) -> None:
        self.family = family
        self.input_names = input_names
        self.scaler = scaler
        self.estimator = estimator
        self.threshold = threshold
        self.steady_seconds = steady_seconds

    def raw_scores(self, x: Floats) -> Floats:
        """Score complete rows (no NaN): `-score_samples` of the scaled rows, in chunks."""
        out: Floats = np.empty(x.shape[0], dtype=np.float64)
        for start in range(0, x.shape[0], CHUNK_ROWS):
            chunk = x[start : start + CHUNK_ROWS]
            out[start : start + chunk.shape[0]] = -self.estimator.score_samples(
                self.scaler.transform(chunk)
            )
        return out

    def evaluate(self, x: Floats, age: Floats) -> tuple[Floats, Bools, Strings]:
        """Per row of `x` (columns in `input_names` order) and its `comp_age_s`: score,
        `is_anomaly` and status."""
        n = x.shape[0]
        status: Strings = np.full(n, TRANSITION, dtype=object)
        steady = age >= self.steady_seconds  # NaN compares False: a transition
        complete = ~np.isnan(x).any(axis=1)
        status[steady & ~complete] = MISSING
        rows = np.flatnonzero(steady & complete)
        status[rows] = SCORED
        scores: Floats = np.full(n, np.nan)
        if rows.size:
            scores[rows] = self.raw_scores(x[rows])
        flagged: Bools = scores > self.threshold  # NaN never flags
        return scores, flagged, status

    def predict(
        self, context: Any, model_input: pd.DataFrame, params: dict[str, Any] | None = None
    ) -> pd.DataFrame:
        missing = [c for c in (*self.input_names, COMP_AGE) if c not in model_input.columns]
        if missing:
            raise ValueError(f"model input lacks column(s): {', '.join(missing)}")
        x = model_input[list(self.input_names)].to_numpy(dtype=np.float64, na_value=np.nan)
        age = model_input[COMP_AGE].to_numpy(dtype=np.float64, na_value=np.nan)
        scores, flagged, status = self.evaluate(x, age)
        # Plain arrays, not Series: a Series would be aligned on its own index.
        return pd.DataFrame(
            {"score": scores, "is_anomaly": flagged, "status": status}, index=model_input.index
        )

"""The champion model from the MLflow registry (docs/mlflow.md, model contract).

At startup the `champion` alias is resolved once to a version, and that exact version is
loaded; a later alias move takes effect on the next start. The scorer hands the model every
`iip_core.features` column; the model picks the inputs it was trained on and ignores the rest.
"""

from collections.abc import Callable, Mapping, Sequence
from typing import Any, Final, Protocol

import mlflow
import numpy as np
import pandas as pd
from iip_core.features import FEATURE_NAMES, Features
from iip_processor.loop import FatalError
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

from iip_scorer.loop import Verdict

REGISTERED_MODEL: Final = "iip_anomaly_detector"
ALIAS: Final = "champion"
_NOT_FOUND: Final = frozenset({"RESOURCE_DOES_NOT_EXIST", "INVALID_PARAMETER_VALUE"})
START_HINT: Final = (
    "start it with `docker compose --profile ml up -d` and set MLFLOW_TRACKING_URI in .env"
)


class StartupError(Exception):
    """MLflow is unreachable, unset, or has no champion; the message says how to fix it."""


class Predictor(Protocol):
    def predict(self, data: pd.DataFrame) -> Any: ...


class Registry(Protocol):
    def get_model_version_by_alias(self, name: str, alias: str) -> Any: ...


class ChampionModel:
    """The loop's `Model`: one `predict` call per batch."""

    def __init__(self, predictor: Predictor, name: str, version: str) -> None:
        self._predictor = predictor
        self.name = name
        self.version = version

    def score(self, rows: Sequence[Features]) -> list[Verdict]:
        frame = pd.DataFrame(list(rows), columns=list(FEATURE_NAMES), dtype=np.float64)
        try:
            out = self._predictor.predict(frame)
            scores = out["score"].to_numpy(dtype=np.float64)
            flags = out["is_anomaly"].to_numpy(dtype=bool)
            status = [str(s) for s in out["status"]]
        except (KeyError, TypeError, ValueError, MlflowException) as exc:
            raise FatalError(f"model {self.name} v{self.version} failed: {exc}") from exc
        return [
            Verdict(s, float(v), bool(f)) for s, v, f in zip(status, scores, flags, strict=True)
        ]


def load_champion(
    env: Mapping[str, str],
    name: str = REGISTERED_MODEL,
    registry: Callable[[], Registry] = MlflowClient,
    load: Callable[[str], Predictor] = mlflow.pyfunc.load_model,
) -> ChampionModel:
    """Resolve `name@champion` to its version and load that version."""
    uri = env.get("MLFLOW_TRACKING_URI")
    if not uri:
        raise StartupError(f"MLFLOW_TRACKING_URI is not set; {START_HINT}")
    mlflow.set_tracking_uri(uri)
    try:
        version = str(registry().get_model_version_by_alias(name, ALIAS).version)
    except MlflowException as exc:
        if exc.error_code in _NOT_FOUND:
            raise StartupError(
                f"no {name}@{ALIAS} in the registry at {uri}; train and register it with "
                "`scripts/train_anomaly_models.py`"
            ) from exc
        raise StartupError(
            f"cannot reach MLflow at {uri} ({exc.error_code}); {START_HINT}"
        ) from exc
    except OSError as exc:  # requests' connection errors are OSErrors
        raise StartupError(
            f"cannot reach MLflow at {uri} ({type(exc).__name__}); {START_HINT}"
        ) from exc
    try:
        predictor = load(f"models:/{name}/{version}")
    except (MlflowException, OSError) as exc:
        raise StartupError(f"cannot load {name} version {version} from {uri}: {exc}") from exc
    return ChampionModel(predictor, name, version)

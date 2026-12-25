"""MLflow tracking for the anomaly models (feature 17b): runs, registry versions, champion.

Each training invocation logs one run per model family in one experiment and registers each
logged model as a new version of one registered model. The `champion` alias then moves to the
selected version (docs/mlflow.md). Names are parameters so the live test can use throwaway
`iip_test_` names. The server comes from `MLFLOW_TRACKING_URI`.

`AnomalyModel` is pickled by value (`cloudpickle.register_pickle_by_value`), so a loaded model
needs mlflow, scikit-learn, pandas and numpy, but no project package.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from importlib.metadata import version
from typing import Final

import cloudpickle
import mlflow
from mlflow.tracking import MlflowClient

from iip_ml import anomaly_model
from iip_ml.anomaly_model import AnomalyModel

EXPERIMENT: Final = "iip_anomaly"
REGISTERED_MODEL: Final = "iip_anomaly_detector"
ALIAS: Final = "champion"
ARTIFACT_NAME: Final = "model"


def requirements() -> list[str]:
    """The pinned runtime a loaded model needs, from the installed versions."""
    return [f"{p}=={version(p)}" for p in ("mlflow-skinny", "scikit-learn", "pandas", "numpy")]


@dataclass(frozen=True)
class TrackedRun:
    family: str
    run_id: str
    version: str


def experiment_id(name: str) -> str:
    """The id of the named active experiment, created when absent."""
    client = MlflowClient()
    found = client.get_experiment_by_name(name)
    if found is None:
        return str(client.create_experiment(name))
    if found.lifecycle_stage != "active":
        raise ValueError(f"experiment {name!r} is deleted; restore it or pick another name")
    return str(found.experiment_id)


def log_model_run(
    model: AnomalyModel,
    *,
    experiment: str,
    model_name: str,
    params: Mapping[str, str | int | float],
    metrics: Mapping[str, float],
    tags: Mapping[str, str],
) -> TrackedRun:
    """One run with params, metrics and tags, its model logged and registered as a new
    version of `model_name`."""
    cloudpickle.register_pickle_by_value(anomaly_model)
    try:
        with mlflow.start_run(
            experiment_id=experiment_id(experiment), run_name=model.family
        ) as run:
            mlflow.log_params(dict(params))
            mlflow.log_metrics(dict(metrics))
            mlflow.set_tags(dict(tags))
            info = mlflow.pyfunc.log_model(
                name=ARTIFACT_NAME,
                python_model=model,
                registered_model_name=model_name,
                pip_requirements=requirements(),
            )
    finally:
        cloudpickle.unregister_pickle_by_value(anomaly_model)
    return TrackedRun(
        family=model.family, run_id=run.info.run_id, version=str(info.registered_model_version)
    )


def set_champion(model_name: str, model_version: str) -> None:
    """Point the `champion` alias of `model_name` at `model_version`."""
    MlflowClient().set_registered_model_alias(model_name, ALIAS, model_version)

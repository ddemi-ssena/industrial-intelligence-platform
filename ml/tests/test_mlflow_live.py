"""Live round trip against the MLflow tracking server of the `ml` compose profile.

Skipped unless MLFLOW_TRACKING_URI is set; run with
`uv run --env-file .env pytest ml/tests/test_mlflow_live.py` while the profile is up
(docs/mlflow.md). The experiment and the registered model are named `iip_test_<hex>` and are
removed afterwards, also when an assertion fails. MLflow only soft-deletes experiments, so the
deleted experiment stays in the backend store under its name.
"""

import os
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import mlflow
import pandas as pd
import pytest
from mlflow.pyfunc.model import PythonModel
from mlflow.tracking import MlflowClient

pytestmark = pytest.mark.skipif(
    not os.environ.get("MLFLOW_TRACKING_URI"),
    reason="MLFLOW_TRACKING_URI not set; run with `uv run --env-file .env pytest`",
)

ALIAS = "smoke"
ARTIFACT_TEXT = "iip mlflow smoke artifact\n"


class PlusOne(PythonModel):
    """Throwaway model: its prediction is its input plus one."""

    def predict(self, context: Any, model_input: pd.DataFrame, params: Any = None) -> pd.DataFrame:
        return model_input + 1


@pytest.fixture
def name() -> Iterator[str]:
    """A fresh `iip_test_<hex>` name; deletes the model and the experiment of that name after."""
    name = f"iip_test_{uuid.uuid4().hex[:16]}"
    client = MlflowClient()
    try:
        yield name
    finally:
        if client.search_registered_models(filter_string=f"name = '{name}'"):
            client.delete_registered_model(name)
        experiment = client.get_experiment_by_name(name)
        if experiment is not None:
            client.delete_experiment(experiment.experiment_id)


def test_a_run_and_a_registered_model_round_trip(name: str, tmp_path: Path) -> None:
    client = MlflowClient()
    experiment_id = client.create_experiment(name)
    note = tmp_path / "note.txt"
    note.write_text(ARTIFACT_TEXT, encoding="utf-8")
    frame = pd.DataFrame({"x": [1.0, 2.5]})

    with mlflow.start_run(experiment_id=experiment_id) as run:
        mlflow.log_param("kind", "smoke")
        mlflow.log_metric("score", 0.5)
        mlflow.log_artifact(str(note))
        info = mlflow.pyfunc.log_model(
            name="model",
            python_model=PlusOne(),
            registered_model_name=name,
            pip_requirements=["mlflow-skinny", "pandas"],
        )

    assert str(info.registered_model_version) == "1"
    client.set_registered_model_alias(name, ALIAS, "1")

    logged = client.get_run(run.info.run_id).data
    assert logged.params == {"kind": "smoke"}
    assert logged.metrics == {"score": 0.5}

    model = mlflow.pyfunc.load_model(f"models:/{name}@{ALIAS}")
    pd.testing.assert_frame_equal(model.predict(frame), pd.DataFrame({"x": [2.0, 3.5]}))

    local = mlflow.artifacts.download_artifacts(
        run_id=run.info.run_id, artifact_path="note.txt", dst_path=str(tmp_path / "download")
    )
    assert Path(local).read_text(encoding="utf-8") == ARTIFACT_TEXT

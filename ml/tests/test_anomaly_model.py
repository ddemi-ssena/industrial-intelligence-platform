"""The logged model's `predict` contract, and that a saved model loads without project code."""

import subprocess
import sys
import textwrap
from io import StringIO
from pathlib import Path

import cloudpickle
import mlflow
import numpy as np
import pandas as pd
import pytest
from iip_ml import anomaly as an
from iip_ml import anomaly_model
from iip_ml.anomaly_model import COMP_AGE, SCORED, TRANSITION, AnomalyModel
from iip_ml.anomaly_tracking import requirements


@pytest.fixture(scope="module")
def model() -> AnomalyModel:
    x = np.random.default_rng(1).normal(size=(300, len(an.MODEL_INPUTS)))
    fitted, _ = an.fit_model(an.ISOLATION_FOREST, x, np.full(300, 1000.0), np.ones(300, bool))
    return fitted


def _frame(rows: int, age: float = 1000.0) -> pd.DataFrame:
    x = np.random.default_rng(2).normal(size=(rows, len(an.MODEL_INPUTS)))
    frame = pd.DataFrame(x, columns=list(an.MODEL_INPUTS))
    frame[COMP_AGE] = age
    return frame


def test_predict_keeps_row_order_index_and_dtypes(model: AnomalyModel) -> None:
    frame = _frame(6).iloc[::-1]  # an unsorted index must survive
    frame.loc[frame.index[0], COMP_AGE] = 5.0
    frame.loc[frame.index[1], COMP_AGE] = None
    out = model.predict(None, frame)
    assert list(out.columns) == ["score", "is_anomaly", "status"]
    assert list(out.index) == list(frame.index)
    assert out["score"].dtype == "float64" and out["is_anomaly"].dtype == "bool"
    assert out["status"].tolist() == [TRANSITION, TRANSITION, *[SCORED] * 4]
    x = frame[list(an.MODEL_INPUTS)].to_numpy()
    expected, _, _ = model.evaluate(x, frame[COMP_AGE].to_numpy(dtype=float))
    np.testing.assert_array_equal(out["score"].to_numpy(), expected)


def test_extra_columns_are_ignored_and_none_counts_as_missing(model: AnomalyModel) -> None:
    frame = _frame(2).astype(object)
    frame["event_id"] = ["a", "b"]
    frame.loc[0, an.MODEL_INPUTS[3]] = None
    assert model.predict(None, frame)["status"].tolist() == ["missing", SCORED]


def test_a_missing_column_raises_naming_it(model: AnomalyModel) -> None:
    with pytest.raises(ValueError, match=r"comp_age_s"):
        model.predict(None, _frame(1).drop(columns=[COMP_AGE]))
    with pytest.raises(ValueError, match=an.MODEL_INPUTS[0]):
        model.predict(None, _frame(1).drop(columns=[an.MODEL_INPUTS[0]]))


_LOAD = textwrap.dedent(
    """
    import importlib.abc, sys

    class Block(importlib.abc.MetaPathFinder):
        def find_spec(self, name, path=None, target=None):
            if name.split(".")[0] in ("iip_ml", "iip_core", "iip_dataset"):
                raise ImportError(f"blocked: {name}")
            return None

    sys.meta_path.insert(0, Block())
    import mlflow.pyfunc, pandas as pd
    model = mlflow.pyfunc.load_model(sys.argv[1])
    frame = pd.read_json(open(sys.argv[2], encoding="utf-8"), orient="split")
    print(model.predict(frame).to_json(orient="split"))
    """
)


def test_a_saved_model_loads_and_predicts_without_project_packages(
    model: AnomalyModel, tmp_path: Path
) -> None:
    path = tmp_path / "model"
    cloudpickle.register_pickle_by_value(anomaly_model)
    try:
        mlflow.pyfunc.save_model(path, python_model=model, pip_requirements=requirements())
    finally:
        cloudpickle.unregister_pickle_by_value(anomaly_model)
    frame = _frame(3)
    frame_path = tmp_path / "frame.json"
    frame_path.write_text(frame.to_json(orient="split"), encoding="utf-8")
    done = subprocess.run(
        [sys.executable, "-I", "-c", _LOAD, str(path), str(frame_path)],
        capture_output=True,
        text=True,
        check=False,
        cwd=tmp_path,
    )
    assert done.returncode == 0, done.stderr[-2000:]
    got = pd.read_json(StringIO(done.stdout.strip().splitlines()[-1]), orient="split")
    np.testing.assert_allclose(got["score"].to_numpy(), model.predict(None, frame)["score"])

"""The scorer's adapters without servers: the model wrapper and loader, the MongoDB store's
error handling, and the CLI's settings checks."""

import math
from collections.abc import Sequence
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest
from iip_core.features import COMP_AGE, FEATURE_NAMES, Features
from iip_processor.loop import FatalError, TransientError
from iip_scorer import cli
from iip_scorer import model as md
from iip_scorer.mongo_store import MongoAnomalies
from mlflow.exceptions import MlflowException
from mlflow.protos.databricks_pb2 import INTERNAL_ERROR, RESOURCE_DOES_NOT_EXIST
from pymongo.errors import AutoReconnect, BulkWriteError, OperationFailure


class Predictor:
    def __init__(self, out: pd.DataFrame | None = None) -> None:
        self.frames: list[pd.DataFrame] = []
        self.out = out

    def predict(self, data: pd.DataFrame) -> Any:
        self.frames.append(data)
        if self.out is not None:
            return self.out
        status = ["transition" if a < 300 else "scored" for a in data[COMP_AGE]]
        return pd.DataFrame(
            {
                "score": [math.nan if s != "scored" else 0.8 for s in status],
                "is_anomaly": [s == "scored" for s in status],
                "status": status,
            }
        )


def _row(age: float) -> Features:
    row: Features = dict.fromkeys(FEATURE_NAMES, 1.0)
    row["tp2_lag_1"] = None
    row[COMP_AGE] = age
    return row


def test_the_model_gets_every_feature_as_floats_and_returns_verdicts() -> None:
    predictor = Predictor()
    verdicts = md.ChampionModel(predictor, "m", "2").score([_row(10.0), _row(400.0)])
    [frame] = predictor.frames
    assert list(frame.columns) == list(FEATURE_NAMES)
    assert all(dtype == "float64" for dtype in frame.dtypes)
    assert math.isnan(frame["tp2_lag_1"].iloc[0])
    assert [v.status for v in verdicts] == ["transition", "scored"]
    assert math.isnan(verdicts[0].score) and verdicts[1].score == 0.8
    assert [v.is_anomaly for v in verdicts] == [False, True]


def test_a_model_output_without_its_columns_is_fatal() -> None:
    model = md.ChampionModel(Predictor(pd.DataFrame({"x": [1.0]})), "m", "2")
    with pytest.raises(FatalError, match="model m v2 failed"):
        model.score([_row(400.0)])


def test_an_mlflow_error_from_predict_is_fatal() -> None:
    class Failing:
        def predict(self, data: pd.DataFrame) -> Any:
            raise MlflowException("schema enforcement failed", error_code=INTERNAL_ERROR)

    with pytest.raises(FatalError, match="model m v2 failed: schema enforcement failed"):
        md.ChampionModel(Failing(), "m", "2").score([_row(400.0)])


class Registry:
    def __init__(self, result: object) -> None:
        self.result = result
        self.asked: list[tuple[str, str]] = []

    def get_model_version_by_alias(self, name: str, alias: str) -> Any:
        self.asked.append((name, alias))
        if isinstance(self.result, Exception):
            raise self.result
        return self.result


ENV = {"MLFLOW_TRACKING_URI": "http://127.0.0.1:5000"}


def test_the_loader_resolves_the_alias_once_and_loads_that_version() -> None:
    registry = Registry(SimpleNamespace(version=7))
    loaded: list[str] = []

    def load(uri: str) -> Predictor:
        loaded.append(uri)
        return Predictor()

    model = md.load_champion(ENV, registry=lambda: registry, load=load)
    assert registry.asked == [("iip_anomaly_detector", "champion")]
    assert loaded == ["models:/iip_anomaly_detector/7"]
    assert (model.name, model.version) == ("iip_anomaly_detector", "7")


@pytest.mark.parametrize(
    ("result", "message"),
    [
        (MlflowException("gone", error_code=RESOURCE_DOES_NOT_EXIST), "no iip_anomaly_detector"),
        (MlflowException("down", error_code=INTERNAL_ERROR), "cannot reach MLflow"),
        (ConnectionError("refused"), "cannot reach MLflow"),
    ],
)
def test_loader_errors_are_startup_errors(result: Exception, message: str) -> None:
    with pytest.raises(md.StartupError, match=message):
        md.load_champion(ENV, registry=lambda: Registry(result), load=lambda uri: Predictor())


def test_the_loader_needs_a_tracking_uri() -> None:
    with pytest.raises(md.StartupError, match="MLFLOW_TRACKING_URI is not set"):
        md.load_champion({}, registry=lambda: Registry(None), load=lambda uri: Predictor())


class Collection:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.calls: list[tuple[list[dict[str, object]], bool]] = []

    def insert_many(self, documents: Sequence[dict[str, object]], *, ordered: bool) -> Any:
        self.calls.append((list(documents), ordered))
        if self.error is not None:
            raise self.error
        return None


DOCS: list[dict[str, object]] = [{"_id": "anomaly:a"}, {"_id": "anomaly:b"}]


def test_the_store_inserts_unordered() -> None:
    collection = Collection()
    assert MongoAnomalies(collection).insert(DOCS) == 2
    assert collection.calls == [(DOCS, False)]
    assert MongoAnomalies(collection).insert([]) == 0
    assert len(collection.calls) == 1


def _bulk(codes: Sequence[int], inserted: int, concern: bool = False) -> BulkWriteError:
    details = {
        "writeErrors": [{"code": c, "errmsg": "e"} for c in codes],
        "writeConcernErrors": [{"code": 64}] if concern else [],
        "nInserted": inserted,
    }
    return BulkWriteError(details)


def test_duplicates_count_as_stored() -> None:
    assert MongoAnomalies(Collection(_bulk([11000], 1))).insert(DOCS) == 1


@pytest.mark.parametrize(
    "error",
    [_bulk([121], 1), _bulk([11000], 1, concern=True), OperationFailure("denied", 13)],
)
def test_other_write_errors_are_fatal(error: Exception) -> None:
    with pytest.raises(FatalError):
        MongoAnomalies(Collection(error)).insert(DOCS)


@pytest.mark.parametrize(
    ("details", "text"),
    [
        (
            {"writeErrors": [{"code": 121, "errmsg": "refused", "op": {"a": "SECRET-VALUE"}}]},
            "code 121: refused",
        ),
        ({"writeConcernErrors": [{"code": 64, "errmsg": "timed out"}]}, "code 64: timed out"),
    ],
)
def test_a_fatal_write_names_the_reason_but_not_the_document(
    details: dict[str, Any], text: str
) -> None:
    with pytest.raises(FatalError) as failure:
        MongoAnomalies(Collection(BulkWriteError(details))).insert(DOCS)
    assert str(failure.value) == f"machine_events insert failed: {text}"


def test_connection_problems_are_transient() -> None:
    with pytest.raises(TransientError):
        MongoAnomalies(Collection(AutoReconnect("down"))).insert(DOCS)


def test_cli_needs_settings_and_never_shows_the_password(
    caplog: pytest.LogCaptureFixture,
) -> None:
    assert cli.main([], {"MONGO_ROOT_PASSWORD": "secret-pw"}) == 1
    assert "MONGO_ROOT_USERNAME" in caplog.text
    assert "secret-pw" not in caplog.text


def test_cli_help_documents_settings_and_exit_codes(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as stop:
        cli.parse_args(["--help"], {})
    assert stop.value.code == 0
    text = " ".join(capsys.readouterr().out.split())
    for word in (
        "MLFLOW_TRACKING_URI",
        "REDIS_PORT",
        "MONGO_ROOT_USERNAME",
        "Exit 0",
        "2: stopped",
        "may stay unpublished",
    ):
        assert word in text

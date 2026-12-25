"""Unit tests of `iip_api.models` and `/api/models/performance` with a fake MLflow registry."""

from types import SimpleNamespace
from typing import Any

import pytest
import requests
from fastapi.testclient import TestClient
from iip_api import models
from iip_api.app import create_app
from mlflow.exceptions import MlflowException
from mlflow.protos.databricks_pb2 import RESOURCE_DOES_NOT_EXIST, TEMPORARILY_UNAVAILABLE

T0 = 1766221923456  # 2025-12-20T09:12:03.456Z


def _version(version: str, run_id: str | None) -> Any:
    return SimpleNamespace(
        version=version,
        aliases=[],  # as MLflow's version search returns them
        status="READY",
        creation_timestamp=T0 + int(version),
        run_id=run_id,
    )


def _run(family: str, **metrics: float) -> Any:
    return SimpleNamespace(data=SimpleNamespace(params={"family": family}, metrics=metrics))


class _Registry:
    def __init__(
        self,
        versions: list[Any],
        runs: dict[str, Any],
        error: Exception | None = None,
        aliases: dict[str, str] | None = None,
        exists: bool = True,
    ) -> None:
        self.versions, self.runs, self.error = versions, runs, error
        self.aliases, self.exists = aliases or {}, exists
        self.filters: list[str] = []

    def get_registered_model(self, name: str) -> Any:
        if self.error:
            raise self.error
        if not self.exists:
            raise MlflowException(f"Registered Model '{name}' not found", RESOURCE_DOES_NOT_EXIST)
        return SimpleNamespace(name=name, aliases=self.aliases)

    def search_model_versions(self, filter_string: str) -> list[Any]:
        self.filters.append(filter_string)
        if self.error:
            raise self.error
        return self.versions

    def get_run(self, run_id: str) -> Any:
        if run_id not in self.runs:
            raise MlflowException(f"Run '{run_id}' not found", RESOURCE_DOES_NOT_EXIST)
        return self.runs[run_id]


def _registry() -> _Registry:
    return _Registry(
        [
            _version("2", "run-lof"),
            _version("10", "run-if"),
            _version("1", "run-if-old"),
        ],
        {
            "run-if": _run("isolation_forest", event_recall=1.0, false_positive_rate=0.031),
            "run-lof": _run("lof", event_recall=0.5, threshold=float("nan")),
            "run-if-old": _run("isolation_forest", fit_seconds=float("inf")),
        },
        aliases={"smoke": "10", "champion": "10"},
    )


def test_versions_are_newest_first_with_their_metrics_and_the_champion() -> None:
    registry = _registry()
    result = models.performance(registry)
    assert registry.filters == ["name='iip_anomaly_detector'"]
    assert result["model_name"] == "iip_anomaly_detector"
    assert result["champion_version"] == "10"
    assert [v["version"] for v in result["versions"]] == ["10", "2", "1"]
    assert result["versions"][0] == {
        "version": "10",
        "aliases": ["champion", "smoke"],
        "is_champion": True,
        "status": "READY",
        "created_at": "2025-12-20T09:12:03.466Z",
        "run_id": "run-if",
        "family": "isolation_forest",
        "metrics": {"event_recall": 1.0, "false_positive_rate": 0.031},
    }
    assert [v["is_champion"] for v in result["versions"]] == [True, False, False]


def test_non_finite_metrics_become_null() -> None:
    versions = models.performance(_registry())["versions"]
    assert versions[1]["metrics"] == {"event_recall": 0.5, "threshold": None}
    assert versions[2]["metrics"] == {"fit_seconds": None}


def test_a_version_without_a_run_or_whose_run_is_gone_has_no_metrics() -> None:
    registry = _Registry([_version("2", "deleted-run"), _version("1", None)], {})
    versions = models.performance(registry)["versions"]
    assert [(v["run_id"], v["family"], v["metrics"]) for v in versions] == [
        ("deleted-run", None, {}),
        (None, None, {}),
    ]


def test_no_registered_model_and_no_champion() -> None:
    assert models.performance(_Registry([], {}, exists=False)) == {
        "model_name": "iip_anomaly_detector",
        "champion_version": None,
        "versions": [],
    }
    result = models.performance(_Registry([_version("1", None)], {}))
    assert result["champion_version"] is None


@pytest.mark.parametrize(
    "error",
    [
        requests.exceptions.ConnectionError("refused"),
        MlflowException("API request failed", TEMPORARILY_UNAVAILABLE),
    ],
)
def test_an_unreachable_registry_raises(error: Exception) -> None:
    with pytest.raises(models.RegistryUnavailableError):
        models.performance(_Registry([], {}, error))


def test_another_run_error_is_unavailable_too() -> None:
    registry = _Registry([_version("1", "run")], {})
    registry.get_run = lambda run_id: (_ for _ in ()).throw(  # type: ignore[method-assign]
        MlflowException("boom", TEMPORARILY_UNAVAILABLE)
    )
    with pytest.raises(models.RegistryUnavailableError):
        models.performance(registry)


# ---------------------------------------------------------------- route


class _Closing:
    def __getitem__(self, name: str) -> dict[str, None]:
        return {"sensor_readings": None, "machine_events": None}

    def close(self) -> None: ...

    async def aclose(self) -> None: ...


def _client(registry: Any) -> TestClient:
    app = create_app(_Closing(), _Closing(), _Closing(), registry=registry)  # type: ignore[arg-type]
    return TestClient(app)


def test_the_route_serves_the_registry() -> None:
    response = _client(_registry()).get("/api/models/performance")
    assert response.status_code == 200
    body = response.json()
    assert body["champion_version"] == "10"
    assert body["versions"][1]["metrics"] == {"event_recall": 0.5, "threshold": None}


def test_without_a_tracking_uri_the_route_is_503() -> None:
    response = _client(None).get("/api/models/performance")
    assert response.status_code == 503
    assert response.json() == {"detail": "model registry not configured; set MLFLOW_TRACKING_URI"}


def test_an_unreachable_registry_is_503(caplog: pytest.LogCaptureFixture) -> None:
    registry = _Registry([], {}, requests.exceptions.ConnectionError("refused"))
    response = _client(registry).get("/api/models/performance")
    assert response.status_code == 503
    assert response.json() == {"detail": "model registry unavailable"}
    assert "ConnectionError" in caplog.text

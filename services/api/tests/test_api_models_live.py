"""`/api/models/performance` against the MLflow server of the `ml` compose profile.

Skipped unless MLFLOW_TRACKING_URI is set; run with `uv run --env-file .env pytest services/api`
while the profile is up (docs/mlflow.md). The experiment and the registered model are named
`iip_test_<hex>` and are removed afterwards, also when an assertion fails; the real
`iip_anomaly_detector` is never touched. MLflow only soft-deletes experiments.
"""

import os
import uuid
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient
from iip_api import models
from iip_api.app import create_app
from mlflow.tracking import MlflowClient

URI = os.environ.get("MLFLOW_TRACKING_URI", "")

pytestmark = pytest.mark.skipif(
    not URI, reason="MLFLOW_TRACKING_URI not set; run with `uv run --env-file .env pytest`"
)


@pytest.fixture
def name() -> Iterator[str]:
    name = f"iip_test_{uuid.uuid4().hex[:16]}"
    client = MlflowClient(tracking_uri=URI)
    try:
        yield name
    finally:
        if client.search_registered_models(filter_string=f"name = '{name}'"):
            client.delete_registered_model(name)
        experiment = client.get_experiment_by_name(name)
        if experiment is not None:
            client.delete_experiment(experiment.experiment_id)


def _register(client: MlflowClient, name: str, experiment_id: str, family: str, **m: float) -> str:
    run = client.create_run(experiment_id, run_name=family)
    run_id: str = run.info.run_id
    client.log_param(run_id, "family", family)
    for key, value in m.items():
        client.log_metric(run_id, key, value)
    client.set_terminated(run_id)
    client.create_model_version(name, source=f"{run.info.artifact_uri}/model", run_id=run_id)
    return run_id


class _Closing:
    def __getitem__(self, _: str) -> dict[str, None]:
        return {"sensor_readings": None, "machine_events": None}

    def close(self) -> None: ...

    async def aclose(self) -> None: ...


def test_the_route_reads_versions_metrics_and_the_champion(
    name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = MlflowClient(tracking_uri=URI)
    experiment_id = client.create_experiment(name)
    client.create_registered_model(name)
    first = _register(client, name, experiment_id, "isolation_forest", event_recall=1.0)
    second = _register(client, name, experiment_id, "lof", event_recall=0.5, threshold=2.0)
    client.set_registered_model_alias(name, models.ALIAS, "1")

    real = models.performance
    monkeypatch.setattr(models, "performance", lambda registry: real(registry, name))
    fake: Any = _Closing()
    app = create_app(fake, fake, fake, registry=client)
    response = TestClient(app).get("/api/models/performance")

    assert response.status_code == 200
    body = response.json()
    assert body["model_name"] == name and body["champion_version"] == "1"
    assert [
        (v["version"], v["run_id"], v["family"], v["is_champion"]) for v in body["versions"]
    ] == [
        ("2", second, "lof", False),
        ("1", first, "isolation_forest", True),
    ]
    assert body["versions"][0]["metrics"] == {"event_recall": 0.5, "threshold": 2.0}
    assert body["versions"][1]["aliases"] == ["champion"]
    assert body["versions"][1]["created_at"].endswith("Z")

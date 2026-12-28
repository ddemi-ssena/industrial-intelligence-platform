"""The rules every service in docker-compose.yml follows, checked without Docker."""

from pathlib import Path
from typing import Any

import pytest
import yaml

COMPOSE: dict[str, Any] = yaml.safe_load(
    (Path(__file__).parents[3] / "docker-compose.yml").read_text("utf-8")
)
SERVICES: dict[str, dict[str, Any]] = COMPOSE["services"]
# Jobs that run to completion: their exit code is the signal, not a health check.
JOBS = {"kafka-init", "mongo-init", "airflow-init", "producer"}


@pytest.mark.parametrize("name", SERVICES)
def test_every_service_has_limits_and_a_profile(name: str) -> None:
    service = SERVICES[name]
    assert service["mem_limit"]
    assert service["logging"]["driver"] == "json-file"
    assert set(service["logging"]["options"]) == {"max-size", "max-file"}
    assert service["profiles"]
    if name in JOBS:
        assert service["restart"] == "no"
    else:
        assert service["restart"] == "unless-stopped"
        assert service["healthcheck"]["test"]
    assert all(port.startswith("127.0.0.1:") for port in service.get("ports", []))


@pytest.mark.parametrize("name", SERVICES)
def test_dependencies_start_with_every_profile_of_the_service(name: str) -> None:
    service = SERVICES[name]
    for needed, rule in service.get("depends_on", {}).items():
        assert set(service["profiles"]) <= set(SERVICES[needed]["profiles"]), needed
        expected = "service_completed_successfully" if needed in JOBS else "service_healthy"
        assert rule["condition"] == expected, needed


def test_mongo_is_healthy_only_when_other_containers_can_reach_it() -> None:
    # The image's first start runs a setup-only server on 127.0.0.1; pinging that is too early.
    assert '--host "$$HOSTNAME"' in SERVICES["mongo"]["healthcheck"]["test"][1]


def test_the_app_profile_is_the_live_stack_without_the_producer() -> None:
    app = {name for name, service in SERVICES.items() if "app" in service["profiles"]}
    assert {"processor", "scorer", "api", "frontend"} <= app
    assert "producer" not in app


@pytest.mark.parametrize("name", ["processor", "scorer", "api"])
def test_containers_use_service_names_and_never_the_host_ports(name: str) -> None:
    env = SERVICES[name]["environment"]
    assert (env["MONGO_HOST"], env["MONGO_PORT"]) == ("mongo", "27017")
    assert (env["REDIS_HOST"], env["REDIS_PORT"]) == ("redis", "6379")


@pytest.mark.parametrize("name", ["processor", "scorer", "api", "producer"])
def test_the_service_containers_log_json(name: str) -> None:
    assert SERVICES[name]["environment"]["IIP_LOG_FORMAT"] == "json"

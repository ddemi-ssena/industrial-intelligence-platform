"""Unit tests of the settings, `/api/health` and `/api/machines/{id}/status`, with fake clients."""

import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import uvicorn.config
from fastapi.testclient import TestClient
from iip_api import cli, live
from iip_api import settings as st
from iip_api.app import create_app
from iip_core.events import ANALOG_SENSORS, DEFAULT_MACHINE_ID, DIGITAL_SENSORS
from pymongo.errors import ServerSelectionTimeoutError
from redis.exceptions import ConnectionError as RedisConnectionError

SECRET = "s3cret-password"
ENV = {"MONGO_ROOT_USERNAME": "u", "MONGO_ROOT_PASSWORD": SECRET}
MACHINE = DEFAULT_MACHINE_ID
URL = f"/api/machines/{MACHINE}/status"


class _Pipeline:
    def __init__(self, redis: "_Redis") -> None:
        self.redis = redis
        self.calls: list[Callable[[], Any]] = []

    def exists(self, key: str) -> None:
        self.calls.append(lambda: int(key in self.redis.data))

    def get(self, key: str) -> None:
        self.calls.append(lambda: self.redis.get(key))

    def hgetall(self, key: str) -> None:
        self.calls.append(lambda: self.redis.data.get(key, {}))

    def execute(self) -> list[Any]:
        return [call() for call in self.calls]


class _Redis:
    def __init__(self, data: dict[str, Any] | None = None, error: Exception | None = None) -> None:
        self.data = data or {}
        self.error = error

    def ping(self) -> bool:
        if self.error:
            raise self.error
        return True

    def get(self, key: str) -> Any:
        if self.error:
            raise self.error
        return self.data.get(key)

    def pipeline(self, transaction: bool = True) -> _Pipeline:
        return _Pipeline(self)

    def close(self) -> None: ...


class _Admin:
    def __init__(self, error: Exception | None) -> None:
        self.error = error

    def command(self, name: str) -> dict[str, int]:
        if self.error:
            raise self.error
        return {"ok": 1}


class _Mongo:
    def __init__(self, error: Exception | None = None) -> None:
        self.admin = _Admin(error)

    def __getitem__(self, name: str) -> dict[str, None]:
        # the history and anomaly endpoints are tested in test_history.py and test_api_anomalies.py
        return {"sensor_readings": None, "machine_events": None}

    def close(self) -> None: ...


class _AsyncRedis:
    async def aclose(self) -> None: ...


def _client(redis: _Redis | None = None, mongo: _Mongo | None = None) -> TestClient:
    app = create_app(redis or _Redis(), _AsyncRedis(), mongo or _Mongo())  # type: ignore[arg-type]
    return TestClient(app)


def _hash(**overrides: str) -> dict[bytes, bytes]:
    fields = {
        "event_id": "mp3-abc",
        "timestamp": "2020-04-01T00:00:10Z",
        "ts_ms": "1585699210000",
        "processing_version": "1",
    }
    fields.update(dict.fromkeys(ANALOG_SENSORS, "1.5"))
    fields["Oil_temperature"] = "53.60000000000001"
    fields.update(dict.fromkeys(DIGITAL_SENSORS, "1"))
    fields.update(overrides)
    return {k.encode(): v.encode() for k, v in fields.items()}


def _state(prefix: str = "v1:", **extra: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        f"{prefix}machine:{MACHINE}:status": b"online",
        f"{prefix}dashboard:total_events": b"73306",
        f"{prefix}dashboard:last_update": b"1766313804123",
        f"{prefix}machine:{MACHINE}:latest_reading": _hash(),
    }
    data.update(extra)
    return data


# ---------------------------------------------------------------- settings and CLI


def test_settings_read_the_env_and_hide_the_password() -> None:
    settings = st.settings_from_env({**ENV, "REDIS_PORT": "6380", "MONGO_DATABASE": "x"})
    assert (settings.redis_port, settings.mongo_port, settings.mongo_database) == (6380, 27017, "x")
    assert SECRET not in repr(settings)


def test_the_hosts_default_to_this_machine_and_follow_the_environment() -> None:
    for env in (ENV, {**ENV, "REDIS_HOST": "", "MONGO_HOST": ""}):
        settings = st.settings_from_env(env)
        assert (settings.redis_host, settings.mongo_host) == ("127.0.0.1", "localhost")
    settings = st.settings_from_env({**ENV, "REDIS_HOST": "redis", "MONGO_HOST": "mongo"})
    assert st.make_redis(settings).connection_pool.connection_kwargs["host"] == "redis"
    assert st.make_async_redis(settings).connection_pool.connection_kwargs["host"] == "redis"
    with st.make_mongo(settings) as mongo:
        assert mongo._topology_settings.seeds == {("mongo", 27017)}


def test_the_marts_folder_defaults_to_the_warehouse_and_follows_iip_marts_dir() -> None:
    assert st.settings_from_env(ENV).marts_dir == Path("warehouse/marts")
    assert st.settings_from_env({**ENV, "IIP_MARTS_DIR": "/tmp/m"}).marts_dir == Path("/tmp/m")


@pytest.mark.parametrize(
    ("env", "message"),
    [
        ({}, "MONGO_ROOT_USERNAME and MONGO_ROOT_PASSWORD not set"),
        ({**ENV, "REDIS_PORT": "abc"}, "REDIS_PORT must be a port number"),
        ({**ENV, "MONGO_PORT": "70000"}, "MONGO_PORT must be a port number"),
    ],
)
def test_bad_settings_exit_1_without_a_traceback(
    caplog: pytest.LogCaptureFixture, env: dict[str, str], message: str
) -> None:
    assert cli.main([], env) == 1
    assert message in caplog.text
    assert "Traceback" not in caplog.text and SECRET not in caplog.text


def test_the_tracking_uri_is_optional_and_blank_means_unset() -> None:
    assert st.settings_from_env(ENV).mlflow_tracking_uri is None
    assert st.settings_from_env({**ENV, "MLFLOW_TRACKING_URI": "  "}).mlflow_tracking_uri is None
    uri = "http://127.0.0.1:5000"
    settings = st.settings_from_env({**ENV, "MLFLOW_TRACKING_URI": uri})
    assert settings.mlflow_tracking_uri == uri and uri in repr(settings)


@pytest.mark.parametrize("uri", [None, "http://127.0.0.1:5000"])
def test_the_cli_sets_fast_mlflow_defaults_only_when_absent(
    monkeypatch: pytest.MonkeyPatch, uri: str | None
) -> None:
    monkeypatch.delenv("MLFLOW_HTTP_REQUEST_MAX_RETRIES", raising=False)
    monkeypatch.setenv("MLFLOW_HTTP_REQUEST_TIMEOUT", "30")
    apps: list[Any] = []
    monkeypatch.setattr("uvicorn.run", lambda app, **_: apps.append(app))
    env = ENV if uri is None else {**ENV, "MLFLOW_TRACKING_URI": uri}
    assert cli.main([], env) == 0
    assert os.environ["MLFLOW_HTTP_REQUEST_MAX_RETRIES"] == "0"
    assert os.environ["MLFLOW_HTTP_REQUEST_TIMEOUT"] == "30"  # an explicit setting wins
    response = TestClient(apps[0]).get("/api/models/performance")
    if uri is None:
        assert response.json()["detail"].startswith("model registry not configured")


def test_the_api_binds_to_this_machine_unless_told_otherwise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hosts: list[str] = []
    monkeypatch.setattr("uvicorn.run", lambda _app, *, host, **_: hosts.append(host))
    assert cli.main([], ENV) == 0
    assert cli.main(["--host", "0.0.0.0"], ENV) == 0
    assert hosts == ["127.0.0.1", "0.0.0.0"]


def test_json_logs_take_over_uvicorns_handlers(monkeypatch: pytest.MonkeyPatch) -> None:
    configs: list[Any] = []
    monkeypatch.setattr("uvicorn.run", lambda _app, *, log_config, **_: configs.append(log_config))
    assert cli.main([], ENV) == 0
    assert cli.main([], {**ENV, "IIP_LOG_FORMAT": "json"}) == 0
    assert configs[0] is uvicorn.config.LOGGING_CONFIG and configs[1] is None


def test_an_unknown_log_format_exits_1(caplog: pytest.LogCaptureFixture) -> None:
    assert cli.main([], {**ENV, "IIP_LOG_FORMAT": "xml"}) == 1
    assert "IIP_LOG_FORMAT must be text or json" in caplog.text


def test_the_port_option_rejects_a_non_port() -> None:
    assert cli.parse_args([]).port == 8100
    with pytest.raises(SystemExit):
        cli.parse_args(["--port", "0"])


# ---------------------------------------------------------------- health


def test_health_is_ok_when_both_dependencies_answer() -> None:
    response = _client().get("/api/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "checks": {"redis": "ok", "mongodb": "ok"}}


@pytest.mark.parametrize("failing", ["redis", "mongodb"])
def test_health_is_degraded_with_503_when_one_dependency_fails(
    caplog: pytest.LogCaptureFixture, failing: str
) -> None:
    redis_error = RedisConnectionError(f"connect failed {SECRET}")
    mongo_error = ServerSelectionTimeoutError(f"no server {SECRET}")
    client = _client(
        _Redis(error=redis_error if failing == "redis" else None),
        _Mongo(mongo_error if failing == "mongodb" else None),
    )
    response = client.get("/api/health")
    assert response.status_code == 503
    checks = {"redis": "ok", "mongodb": "ok", failing: "unavailable"}
    assert response.json() == {"status": "degraded", "checks": checks}
    assert SECRET not in response.text and SECRET not in caplog.text


# ---------------------------------------------------------------- status


def test_status_online_with_a_reading() -> None:
    response = _client(_Redis(_state())).get(URL)
    assert response.status_code == 200
    body = response.json()
    assert body["machine_id"] == MACHINE
    assert body["status"] == "online"
    assert body["total_events"] == 73306
    assert body["last_update"] == "2025-12-21T10:43:24.123Z"
    reading = body["latest_reading"]
    assert (reading["event_id"], reading["timestamp"]) == ("mp3-abc", "2020-04-01T00:00:10Z")
    assert reading["sensors"]["Oil_temperature"] == 53.60000000000001
    assert reading["sensors"]["COMP"] == 1 and isinstance(reading["sensors"]["COMP"], int)
    assert set(reading["sensors"]) == {*ANALOG_SENSORS, *DIGITAL_SENSORS}
    assert "ts_ms" not in reading


def test_status_reports_the_machine_anomaly_count() -> None:
    data = _state()
    data[f"v1:machine:{MACHINE}:anomaly_count"] = b"1298"
    data["v1:dashboard:anomaly_count"] = b"7"  # the dashboard total is not the machine count
    assert _client(_Redis(data)).get(URL).json()["anomaly_count"] == 1298
    assert _client(_Redis(_state())).get(URL).json()["anomaly_count"] == 0


def test_status_offline_when_the_heartbeat_expired() -> None:
    data = _state()
    del data[f"v1:machine:{MACHINE}:status"]
    assert _client(_Redis(data)).get(URL).json()["status"] == "offline"


def test_status_of_an_empty_live_state() -> None:
    assert _client(_Redis()).get(URL).json() == {
        "machine_id": MACHINE,
        "status": "offline",
        "total_events": 0,
        "anomaly_count": 0,
        "last_update": None,
        "latest_reading": None,
    }


def test_status_reads_the_current_state_version() -> None:
    data = {**_state("v1:", **{"v1:dashboard:total_events": b"5"}), **_state("v3:")}
    data["state:version"] = b"3"
    assert _client(_Redis(data)).get(URL).json()["total_events"] == 73306


@pytest.mark.parametrize(
    "change",
    [
        {"state:version": b"0"},
        {"state:version": b"abc"},
        {"v1:dashboard:total_events": b"012"},
        {"v1:dashboard:total_events": b"-1"},
        {"v1:dashboard:last_update": b"\xff"},
        {f"v1:machine:{MACHINE}:anomaly_count": b"x"},
        {f"v1:machine:{MACHINE}:anomaly_count": b"-3"},
        {"v1:dashboard:last_update": b"9" * 19},
        {f"v1:machine:{MACHINE}:latest_reading": _hash(COMP="2")},
        {f"v1:machine:{MACHINE}:latest_reading": _hash(TP2="nan")},
        {f"v1:machine:{MACHINE}:latest_reading": _hash(TP2="x")},
        {f"v1:machine:{MACHINE}:latest_reading": _hash(timestamp="2020-04-01 00:00:10")},
        {f"v1:machine:{MACHINE}:latest_reading": {b"event_id": b"mp3-abc"}},
    ],
)
def test_an_invalid_live_state_is_503_with_a_hint(change: dict[str, Any]) -> None:
    response = _client(_Redis(_state(**change))).get(URL)
    assert response.status_code == 503
    assert response.json() == {"detail": "live state is invalid; run iip-live-state"}


def test_redis_down_is_503() -> None:
    response = _client(_Redis(error=RedisConnectionError("down"))).get(URL)
    assert response.status_code == 503
    assert response.json() == {"detail": "live state unavailable"}


def test_an_unknown_machine_is_404() -> None:
    response = _client(_Redis(_state())).get("/api/machines/OTHER/status")
    assert response.status_code == 404
    assert response.json() == {"detail": "unknown machine: OTHER"}


def test_build_status_is_pure() -> None:
    status = live.build_status(MACHINE, False, None, b"0", {})
    assert status["last_update"] == "1970-01-01T00:00:00.000Z"

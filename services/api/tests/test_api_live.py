"""Live checks of the API against the real Redis (logical database 15) and MongoDB (a ping only).

Skipped unless `REDIS_PORT` and the MongoDB credentials are in the environment; run them with
`uv run --env-file .env pytest services/api` while the core profile is up. The tests refuse to
start when database 15 holds any key and flush only database 15 afterwards. The stream test
publishes on a private channel, because pub/sub is not scoped by database: a dashboard on the real
`live:events` never sees it. Nothing is written to MongoDB or to Redis database 0.
"""

import os
import socket
import threading
import time
import uuid
from collections.abc import Iterator
from typing import Any

import httpx2
import pytest
import uvicorn
from fastapi import FastAPI
from fastapi.testclient import TestClient
from iip_api import settings as st
from iip_api.app import create_app
from iip_core.events import ANALOG_SENSORS, DEFAULT_MACHINE_ID, DIGITAL_SENSORS
from redis import Redis

pytestmark = pytest.mark.skipif(
    not (os.environ.get("REDIS_PORT") and os.environ.get("MONGO_ROOT_PASSWORD")),
    reason="REDIS_PORT or MongoDB credentials not set; run with `uv run --env-file .env pytest`",
)

TEST_DB = 15
MACHINE = DEFAULT_MACHINE_ID


@pytest.fixture
def settings() -> st.Settings:
    base = st.settings_from_env(os.environ)
    return st.Settings(
        base.redis_port,
        base.mongo_username,
        base.mongo_password,
        base.mongo_port,
        base.mongo_database,
        redis_db=TEST_DB,
    )


@pytest.fixture
def redis(settings: st.Settings) -> Iterator[Redis]:
    client = st.make_redis(settings)
    if client.dbsize():
        pytest.fail(f"Redis database {TEST_DB} is not empty; refusing to run the live tests")
    try:
        yield client
    finally:
        client.flushdb()
        client.close()


def _app(settings: st.Settings, channel: str = "unused", keepalive_s: float = 60.0) -> FastAPI:
    return create_app(
        st.make_redis(settings),
        st.make_async_redis(settings),
        st.make_mongo(settings),
        channel=channel,
        keepalive_s=keepalive_s,
    )


def test_health_pings_the_real_redis_and_mongodb(settings: st.Settings, redis: Redis) -> None:
    with TestClient(_app(settings)) as client:
        response = client.get("/api/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "checks": {"redis": "ok", "mongodb": "ok"}}


def test_status_reads_the_versioned_keys(settings: st.Settings, redis: Redis) -> None:
    reading: dict[Any, Any] = {
        "event_id": "mp3-live",
        "timestamp": "2030-01-01T00:00:05Z",
        "ts_ms": "1893456005000",
        "processing_version": "1",
        **dict.fromkeys(ANALOG_SENSORS, "2.25"),
        **dict.fromkeys(DIGITAL_SENSORS, "0"),
    }
    redis.set("state:version", 2)
    redis.set("v2:dashboard:total_events", 7)
    redis.set("v2:dashboard:last_update", 1893456005123)
    redis.set(f"v2:machine:{MACHINE}:status", "online", ex=60)
    redis.hset(f"v2:machine:{MACHINE}:latest_reading", mapping=reading)
    redis.set("v1:dashboard:total_events", 99)  # the old version must be ignored
    with TestClient(_app(settings)) as client:
        body = client.get(f"/api/machines/{MACHINE}/status").json()
    assert body["status"] == "online"
    assert body["total_events"] == 7
    assert body["last_update"] == "2030-01-01T00:00:05.123Z"
    assert body["latest_reading"]["event_id"] == "mp3-live"
    assert body["latest_reading"]["sensors"]["TP2"] == 2.25
    assert body["latest_reading"]["sensors"]["COMP"] == 0


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def test_the_stream_relays_a_published_message_over_http(
    settings: st.Settings, redis: Redis
) -> None:
    channel = f"iip_test:live:{uuid.uuid4().hex}"
    port = _free_port()
    config = uvicorn.Config(
        _app(settings, channel), host="127.0.0.1", port=port, timeout_graceful_shutdown=1
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 10
        while not server.started:
            assert time.monotonic() < deadline, "the API did not start"
            time.sleep(0.05)
        url = f"http://127.0.0.1:{port}/api/stream"
        # A 60 s keepalive and a 5 s timeout: the headers must arrive at once, not with the
        # first keepalive.
        with httpx2.stream("GET", url, timeout=5) as response:
            assert response.status_code == 200
            assert response.headers["content-type"].startswith("text/event-stream")
            assert response.headers["cache-control"] == "no-cache"
            # The headers arrive after the subscription, so the message cannot be missed.
            assert redis.publish(channel, '{"total_events": 1, "newer": true}') == 1
            lines = []
            for line in response.iter_lines():
                lines.append(line)
                if line.startswith("data:"):
                    break
        assert lines[-2:] == ["event: reading", 'data: {"total_events": 1, "newer": true}']
    finally:
        server.should_exit = True
        thread.join(10)

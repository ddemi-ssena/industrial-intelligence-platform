"""Live checks of the API against the real Redis (logical database 15) and MongoDB.

Skipped unless `REDIS_PORT` and the MongoDB credentials are in the environment; run them with
`uv run --env-file .env pytest services/api` while the core profile is up. The tests refuse to
start when database 15 holds any key and flush only database 15 afterwards. The stream test
publishes on a private channel, because pub/sub is not scoped by database: a dashboard on the real
`live:events` never sees it. The readings test writes only to a throwaway `iip_test_<hex>`
database, which it drops; nothing is written to the `iip` data or to Redis database 0.
"""

import os
import socket
import threading
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx2
import pytest
import uvicorn
from fastapi import FastAPI
from fastapi.testclient import TestClient
from iip_api import anomalies, history
from iip_api import settings as st
from iip_api.app import create_app
from iip_core.events import ANALOG_SENSORS, DEFAULT_MACHINE_ID, DIGITAL_SENSORS
from pymongo import MongoClient
from redis import Redis

pytestmark = pytest.mark.skipif(
    not (os.environ.get("REDIS_PORT") and os.environ.get("MONGO_ROOT_PASSWORD")),
    reason="REDIS_PORT or MongoDB credentials not set; run with `uv run --env-file .env pytest`",
)

TEST_DB = 15
MACHINE = DEFAULT_MACHINE_ID
ANOMALY_MESSAGE = '{"anomaly_count":1,"anomaly_id":"anomaly:mp3-x","score":0.73}'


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


def _app(
    settings: st.Settings,
    channel: str = "unused",
    keepalive_s: float = 60.0,
    database: str = "iip",
) -> FastAPI:
    return create_app(
        st.make_redis(settings),
        st.make_async_redis(settings),
        st.make_mongo(settings),
        database=database,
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
            # The headers arrive after the subscription, so the messages cannot be missed.
            assert redis.publish(channel, '{"total_events": 1, "newer": true}') == 1
            assert redis.publish(channel, ANOMALY_MESSAGE) == 1
            lines = []
            for line in response.iter_lines():
                lines.append(line)
                if (
                    line.startswith("data:")
                    and len([x for x in lines if x.startswith("data:")]) == 2
                ):
                    break
        events = [line for line in lines if line.startswith(("event:", "data:"))]
        assert events == [
            "event: reading",
            'data: {"total_events": 1, "newer": true}',
            "event: anomaly",
            f"data: {ANOMALY_MESSAGE}",
        ]
    finally:
        server.should_exit = True
        thread.join(10)


@pytest.fixture
def scratch(settings: st.Settings) -> Iterator[tuple[str, MongoClient[dict[str, Any]]]]:
    """A throwaway database with a `sensor_readings` time series and a `machine_events`
    collection with its index, like `mongo-init` creates."""
    name = f"iip_test_{uuid.uuid4().hex[:12]}"
    client = st.make_mongo(settings)
    db = client[name]
    db.create_collection(
        history.READINGS,
        timeseries={"timeField": "timestamp", "metaField": "meta", "granularity": "seconds"},
    )
    db[history.READINGS].create_index(
        [("meta.machine_id", 1), ("timestamp", -1)], name="machine_time_desc"
    )
    db[anomalies.EVENTS].create_index(
        [("machine_id", 1), ("timestamp", -1)], name="machine_time_desc"
    )
    try:
        yield name, client
    finally:
        client.drop_database(name)
        client.close()


def _reading(second: int, token: int = 1, tp2: float = 1.5) -> dict[str, Any]:
    return {
        "timestamp": datetime(2020, 6, 5, 10, 0, tzinfo=UTC) + timedelta(seconds=second),
        "meta": {"machine_id": MACHINE, "source": "metropt3"},
        "event_id": f"mp3-{second:032x}",
        "token": token,
        "processing_version": "1",
        **dict.fromkeys(ANALOG_SENSORS, 1.5),
        "TP2": tp2,
        **dict.fromkeys(DIGITAL_SENSORS, 1),
    }


def test_readings_page_through_the_real_time_series(
    settings: st.Settings, scratch: tuple[str, MongoClient[dict[str, Any]]]
) -> None:
    name, client = scratch
    docs = [_reading(s) for s in range(0, 70, 10)]
    docs.append(_reading(30, token=2, tp2=9.0))  # a second copy; token 1 is canonical
    client[name][history.READINGS].insert_many(docs)
    url = f"/api/machines/{MACHINE}/readings"
    with TestClient(_app(settings, database=name)) as api:
        details = api.get(f"/api/machines/{MACHINE}").json()
        seen: list[dict[str, Any]] = []
        params: dict[str, Any] = {"limit": 3, "start": "2020-06-05T10:00:10Z"}
        while True:
            body = api.get(url, params=params).json()
            seen += body["items"]
            if body["next_cursor"] is None:
                break
            params["cursor"] = body["next_cursor"]
        empty = api.get(f"/api/machines/{MACHINE}/readings", params={"end": "2020-06-05T09:00:00Z"})
    assert (details["first_reading"], details["last_reading"]) == (
        "2020-06-05T10:00:00Z",
        "2020-06-05T10:01:00Z",
    )
    assert [r["timestamp"][-5:-1] for r in seen] == ["1:00", "0:50", "0:40", "0:30", "0:20", "0:10"]
    assert [r["sensors"]["TP2"] for r in seen] == [1.5] * 6
    assert empty.json()["items"] == []


def _anomaly(second: int, score: float) -> dict[str, Any]:
    event_id = f"mp3-{second:032x}"
    return {
        "_id": f"anomaly:{event_id}",
        "machine_id": MACHINE,
        "event_type": "anomaly",
        "timestamp": datetime(2020, 6, 5, 10, 0, tzinfo=UTC) + timedelta(seconds=second),
        "event_id": event_id,
        "score": score,
        "model_name": "iip_anomaly_detector",
        "model_version": "1",
        "sensor_data": {**dict.fromkeys(ANALOG_SENSORS, 1.5), **dict.fromkeys(DIGITAL_SENSORS, 1)},
    }


def test_anomalies_page_through_the_real_collection(
    settings: st.Settings, scratch: tuple[str, MongoClient[dict[str, Any]]]
) -> None:
    name, client = scratch
    docs = [_anomaly(s, 0.1 * (s // 10)) for s in range(0, 70, 10)]
    failure = {"_id": "failure:x:1", "machine_id": MACHINE, "event_type": "failure"}
    client[name][anomalies.EVENTS].insert_many(
        [*docs, {**failure, "timestamp": docs[0]["timestamp"]}]
    )
    with TestClient(_app(settings, database=name)) as api:
        seen: list[dict[str, Any]] = []
        params: dict[str, Any] = {"limit": 2, "min_score": 0.2, "machine_id": MACHINE}
        while True:
            body = api.get("/api/anomalies", params=params).json()
            seen += body["items"]
            if body["next_cursor"] is None:
                break
            params["cursor"] = body["next_cursor"]
    assert [a["anomaly_id"] for a in seen] == [d["_id"] for d in reversed(docs[2:])]
    assert seen[0]["sensors"]["COMP"] == 1

"""Live checks of the scorer's MongoDB store and Redis counters against the real servers.

Skipped unless the credentials and `REDIS_PORT` are in the environment; run them with
`uv run --env-file .env pytest services/scorer` while the core profile is up. MongoDB tests use a
throwaway `iip_test_<hex>` database whose `machine_events` validator is copied from the database
`mongo-init` set up; Redis tests use database 15, which must be empty and is flushed afterwards.
"""

import json
import os
import time
import uuid
from collections.abc import Iterator
from typing import Any

import pytest
from iip_core import events as ev
from iip_core.anomalies import anomaly_document, anomaly_message
from iip_processor import mongo_store as ms
from iip_processor import redis_state as rs
from iip_processor.loop import FatalError
from iip_scorer.mongo_store import APP_NAME, COLLECTION, MongoAnomalies
from iip_scorer.redis_counters import RedisCounters
from pymongo.database import Database
from redis import Redis

Doc = dict[str, Any]
TEST_DB = 15
M = ev.DEFAULT_MACHINE_ID


def _event(second: int, machine: str = M) -> ev.SensorEvent:
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 1.5)
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1))
    return ev.build_event(f"2030-01-01 00:00:{second:02d}", values, machine)


E1, E2 = _event(1), _event(2)


@pytest.fixture
def db() -> Iterator[Database[Doc]]:
    if not os.environ.get("MONGO_ROOT_PASSWORD"):
        pytest.skip("MongoDB credentials not set; run with `uv run --env-file .env pytest`")
    settings = ms.settings_from_env(os.environ)
    client = ms.make_client(settings, APP_NAME)
    name = f"iip_test_{uuid.uuid4().hex[:12]}"
    assert name != settings.database
    try:
        ms.check_mongo(client, settings)
        found = list(client[settings.database].list_collections(filter={"name": COLLECTION}))
        if not found:
            pytest.skip(f"{settings.database}.{COLLECTION} missing; re-run mongo-init")
        options = found[0]["options"]
        client[name].create_collection(
            COLLECTION,
            validator=options["validator"],
            validationLevel=options["validationLevel"],
            validationAction=options["validationAction"],
        )
        yield client[name]
    finally:
        client.drop_database(name)
        client.close()


@pytest.fixture
def redis() -> Iterator[Redis]:
    if not os.environ.get("REDIS_PORT"):
        pytest.skip("REDIS_PORT not set; run with `uv run --env-file .env pytest`")
    client = rs.make_client(rs.RedisSettings(rs.settings_from_env(os.environ).port, TEST_DB))
    if client.dbsize():
        pytest.fail(f"Redis database {TEST_DB} is not empty; refusing to run the live tests")
    try:
        yield client
    finally:
        client.flushdb()
        client.close()


def _doc(event: ev.SensorEvent, version: str = "1") -> dict[str, object]:
    return anomaly_document(event, 0.75, "iip_anomaly_detector", version)


def test_a_repeated_insert_keeps_the_first_record(db: Database[Doc]) -> None:
    store = MongoAnomalies(db[COLLECTION])
    assert store.insert([_doc(E1)]) == 1
    assert store.insert([_doc(E1, "2"), _doc(E2)]) == 1  # E1 is a duplicate, E2 is new
    assert db[COLLECTION].count_documents({}) == 2
    assert db[COLLECTION].find_one({"_id": f"anomaly:{E1.event_id}"}) == _doc(E1)


def test_a_record_the_validator_rejects_is_fatal(db: Database[Doc]) -> None:
    bad = {**_doc(E1), "extra": 1}
    with pytest.raises(FatalError, match="121"):
        MongoAnomalies(db[COLLECTION]).insert([bad])


def _live(event: ev.SensorEvent) -> tuple[ev.SensorEvent, bytes]:
    return event, anomaly_message(event, 0.75, "iip_anomaly_detector", "1")


def _private() -> str:
    """A channel no dashboard listens on: pub/sub is not scoped by Redis database."""
    return f"iip_test:live:{uuid.uuid4().hex}"


def test_counters_count_each_anomaly_once(redis: Redis) -> None:
    counters = RedisCounters(redis, _private())
    assert counters.apply([_live(E1), _live(E2)]) == 2
    assert counters.apply([_live(E1)]) == 0
    other = _event(3, "SIM_MACHINE_02")
    assert counters.apply([_live(other)]) == 1
    assert redis.get(f"v1:machine:{M}:anomaly_count") == b"2"
    assert redis.get("v1:machine:SIM_MACHINE_02:anomaly_count") == b"1"
    assert redis.get("v1:dashboard:anomaly_count") == b"3"
    ttl = redis.ttl(f"applied:anomaly:{E1.event_id}")
    assert 86_000 < ttl <= 86_400


def test_counters_follow_the_state_version(redis: Redis) -> None:
    redis.set("state:version", "4")
    assert RedisCounters(redis, _private()).apply([_live(E1)]) == 1
    assert redis.get("v4:dashboard:anomaly_count") == b"1"
    assert redis.get("v1:dashboard:anomaly_count") is None


def test_an_invalid_state_version_is_fatal(redis: Redis) -> None:
    redis.set("state:version", "x")
    with pytest.raises(FatalError, match="state:version"):
        RedisCounters(redis, _private()).apply([_live(E1)])
    assert redis.get(f"applied:anomaly:{E1.event_id}") is None


def test_a_new_anomaly_is_published_once_with_its_count(redis: Redis) -> None:
    channel = _private()
    pubsub = redis.pubsub(ignore_subscribe_messages=True)
    pubsub.subscribe(channel)
    try:
        counters = RedisCounters(redis, channel)
        redis.set(f"v1:machine:{M}:anomaly_count", 6)
        assert counters.apply([_live(E1)]) == 1
        assert counters.apply([_live(E1)]) == 0  # a repeat publishes nothing
        messages = []
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            message = pubsub.get_message(timeout=0.1)
            if message is not None:
                messages.append(message["data"])
        [data] = messages
        expected = json.loads(_live(E1)[1])
        assert json.loads(data) == {"anomaly_count": 7, **expected}
        assert data == b'{"anomaly_count":7,' + _live(E1)[1][1:]  # the JSON bytes, unchanged
    finally:
        pubsub.close()

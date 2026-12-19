"""Live checks of the Redis apply script against the real Redis, in logical database 15.

Skipped unless `REDIS_PORT` is in the environment; run them with
`uv run --env-file .env pytest services/processor` while the core profile is up. The tests
refuse to start when database 15 holds any key, and flush only database 15 afterwards; the
processor's database 0 is never touched.
"""

import json
import os
import time
from collections.abc import Iterator
from typing import Any

import pytest
from iip_core import events as ev
from iip_processor import loop as lp
from iip_processor import redis_state as rs
from redis import Redis
from redis.client import PubSub

pytestmark = pytest.mark.skipif(
    not os.environ.get("REDIS_PORT"),
    reason="REDIS_PORT not set; run with `uv run --env-file .env pytest`",
)

TEST_DB = 15
MACHINE = ev.DEFAULT_MACHINE_ID
V1 = f"v1:machine:{MACHINE}:"


def _event(second: int, oil: float = 53.60000000000001) -> ev.SensorEvent:
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 1.5)
    values["Oil_temperature"] = oil
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1))
    return ev.build_event(f"2030-01-01 00:00:{second:02d}", values)


@pytest.fixture
def client() -> Iterator[Redis]:
    settings = rs.RedisSettings(rs.settings_from_env(os.environ).port, TEST_DB)
    redis = rs.make_client(settings)
    if redis.dbsize():
        pytest.fail(f"Redis database {TEST_DB} is not empty; refusing to run the live tests")
    try:
        yield redis
    finally:
        redis.flushdb()
        redis.close()


@pytest.fixture
def channel(client: Redis) -> Iterator[PubSub]:
    pubsub = client.pubsub(ignore_subscribe_messages=True)
    pubsub.subscribe(rs.CHANNEL)
    try:
        yield pubsub
    finally:
        pubsub.close()


def _deltas(pubsub: PubSub, ids: set[str], wait_s: float = 1.0) -> list[dict[str, Any]]:
    """The deltas published for `ids` within `wait_s` (other publishers are ignored)."""
    found: list[dict[str, Any]] = []
    deadline = time.monotonic() + wait_s
    while time.monotonic() < deadline:
        message = pubsub.get_message(timeout=0.1)
        if message is not None and message["type"] == "message":
            delta = json.loads(message["data"])
            if delta["event_id"] in ids:
                found.append(delta)
    return found


def test_the_first_apply_sets_every_key_and_publishes_one_delta(
    client: Redis, channel: PubSub
) -> None:
    event = _event(1)
    before_ms = int(time.time() * 1000)
    assert rs.RedisLiveState(client).apply([event]) == 1

    assert client.get("v1:dashboard:total_events") == b"1"
    latest = client.hgetall(V1 + "latest_reading")
    assert latest[b"event_id"] == event.event_id.encode()
    assert latest[b"timestamp"] == b"2030-01-01T00:00:01Z"
    assert latest[b"Oil_temperature"] == b"53.60000000000001"
    assert client.get(V1 + "status") == b"online"
    assert 0 < client.ttl(V1 + "status") <= rs.STATUS_TTL_S
    assert 0 < client.ttl(f"applied:reading:{event.event_id}") <= rs.MARKER_TTL_S
    assert client.ttl("v1:dashboard:total_events") == -1  # counters never expire
    last_update = int(client.get("v1:dashboard:last_update") or 0)
    assert before_ms - 5_000 <= last_update <= int(time.time() * 1000) + 5_000
    assert client.get("state:version") is None  # resolved, never written

    [delta] = _deltas(channel, {event.event_id})
    assert delta["total_events"] == 1
    assert delta["newer"] is True
    assert delta["machine_id"] == MACHINE
    assert delta["sensors"]["Oil_temperature"] == 53.60000000000001
    assert delta["sensors"]["COMP"] == 1


def test_a_repeated_apply_changes_nothing_and_publishes_nothing(
    client: Redis, channel: PubSub
) -> None:
    event = _event(2)
    live = rs.RedisLiveState(client)
    assert live.apply([event]) == 1
    _deltas(channel, {event.event_id})
    assert live.apply([event, event]) == 0
    assert client.get("v1:dashboard:total_events") == b"1"
    assert _deltas(channel, {event.event_id}) == []


def test_an_older_event_counts_but_keeps_the_newer_latest_reading(
    client: Redis, channel: PubSub
) -> None:
    newer, older = _event(30, oil=60.0), _event(10, oil=50.0)
    assert rs.RedisLiveState(client).apply([newer, older]) == 2
    assert client.get("v1:dashboard:total_events") == b"2"
    assert client.hget(V1 + "latest_reading", "event_id") == newer.event_id.encode()
    assert client.hget(V1 + "latest_reading", "Oil_temperature") == b"60.0"
    deltas = {d["event_id"]: d for d in _deltas(channel, {newer.event_id, older.event_id})}
    assert deltas[newer.event_id]["newer"] is True
    assert deltas[older.event_id]["newer"] is False
    assert deltas[older.event_id]["total_events"] == 2


def test_keys_follow_the_state_version_pointer(client: Redis) -> None:
    client.set("state:version", "2")
    assert rs.RedisLiveState(client).apply([_event(3)]) == 1
    assert client.get("v2:dashboard:total_events") == b"1"
    assert client.exists(f"v2:machine:{MACHINE}:latest_reading", f"v2:machine:{MACHINE}:status")
    assert not client.keys("v1:*")
    assert client.get("state:version") == b"2"


def test_an_invalid_state_version_is_fatal_and_applies_nothing(client: Redis) -> None:
    client.set("state:version", "two")
    event = _event(4)
    with pytest.raises(lp.FatalError, match="state:version"):
        rs.RedisLiveState(client).apply([event])
    assert not client.exists(f"applied:reading:{event.event_id}")


def test_the_script_is_reloaded_after_a_script_cache_flush(client: Redis) -> None:
    live = rs.RedisLiveState(client)
    assert live.apply([_event(5)]) == 1
    client.script_flush()
    assert live.apply([_event(6)]) == 1
    assert client.get("v1:dashboard:total_events") == b"2"


def test_a_partial_batch_is_finished_on_retry_without_double_counting(client: Redis) -> None:
    first, second = _event(7), _event(8)
    live = rs.RedisLiveState(client)
    assert live.apply([first]) == 1  # the batch died after its first event
    assert live.apply([first, second]) == 1
    assert client.get("v1:dashboard:total_events") == b"2"

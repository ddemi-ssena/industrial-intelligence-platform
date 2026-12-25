"""Live checks of the drift check and the rebuild against the real MongoDB and Redis servers.

Skipped unless the credentials and `REDIS_PORT` are in the environment; run them with
`uv run --env-file .env pytest services/processor` while the core profile is up. Each test uses
a throwaway `iip_test_<hex>` database and Redis database 15, which must be empty at the start
and is flushed afterwards. The live database and Redis database 0 are never touched.
"""

import os
import uuid
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, datetime
from typing import Any

import pytest
from iip_core import events as ev
from iip_core.anomalies import anomaly_document
from iip_core.processing import live_fields, reading_document
from iip_processor import cli_live_state
from iip_processor import live_state as ls
from iip_processor import mongo_store as ms
from iip_processor import redis_state as rs
from iip_processor.loop import FatalError
from iip_processor.persistence import CLAIMED, DONE, PERSISTED
from pymongo.database import Database
from redis import Redis
from redis.exceptions import TimeoutError as RedisTimeoutError

pytestmark = pytest.mark.skipif(
    not (os.environ.get("MONGO_ROOT_PASSWORD") and os.environ.get("REDIS_PORT")),
    reason="MongoDB credentials or REDIS_PORT not set; run with `uv run --env-file .env pytest`",
)

TEST_DB = 15
M = ev.DEFAULT_MACHINE_ID
Doc = dict[str, Any]


def _event(second: int, machine: str = M) -> ev.SensorEvent:
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 1.5)
    values["Oil_temperature"] = 53.60000000000001
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1))
    return ev.build_event(f"2030-01-01 00:00:{second:02d}", values, machine)


E1, E2, E3 = _event(1), _event(2), _event(3)


@pytest.fixture
def db() -> Iterator[Database[Doc]]:
    settings = ms.settings_from_env(os.environ)
    mongo = ms.make_client(settings)
    name = f"iip_test_{uuid.uuid4().hex[:12]}"
    assert name != settings.database
    try:
        ms.check_mongo(mongo, settings)
        mongo[name].create_collection(
            ms.READINGS,
            timeseries={"timeField": "timestamp", "metaField": "meta", "granularity": "seconds"},
        )
        yield mongo[name]
    finally:
        mongo.drop_database(name)
        mongo.close()


def _settings() -> rs.RedisSettings:
    return rs.RedisSettings(rs.settings_from_env(os.environ).port, TEST_DB)


@pytest.fixture
def redis() -> Iterator[Redis]:
    client = rs.make_client(_settings(), ls.CLIENT_NAME)
    if client.dbsize():
        pytest.fail(f"Redis database {TEST_DB} is not empty; refusing to run the live tests")
    try:
        yield client
    finally:
        client.flushdb()
        client.close()


def _store(db: Database[Doc], events: Sequence[ev.SensorEvent], state: str = DONE) -> None:
    for event in events:
        db[ms.READINGS].insert_one(reading_document(event, 1))
        db[ms.LEDGER].insert_one(
            {
                "_id": event.event_id,
                "state": state,
                "owner": "t",
                "token": 1,
                "lease_until": datetime(2030, 1, 1, tzinfo=UTC),
            }
        )


def _load(db: Database[Doc]) -> Callable[[], ls.Expected]:
    return lambda: ls.read_expected(db[ms.LEDGER], db[ms.READINGS], db[ls.MACHINE_EVENTS])


def _flag(db: Database[Doc], events: Sequence[ev.SensorEvent]) -> None:
    db[ls.MACHINE_EVENTS].insert_many([anomaly_document(e, 0.9, "m", "1") for e in events])


def _dump(redis: Redis) -> dict[bytes | str, object]:
    """Every key with its value (TTLs left out: they tick)."""
    return {
        k: redis.hgetall(k) if redis.type(k) == b"hash" else redis.get(k) for k in redis.keys("*")
    }


def _marker(event: ev.SensorEvent) -> str:
    return f"applied:reading:{event.event_id}"


# ------------------------------------------------------------------ expected state


def test_expected_state_of_an_empty_database(db: Database[Doc]) -> None:
    assert _load(db)() == ls.Expected(0, 0, (), {}, {})


def test_expected_state_uses_the_newest_done_reading(
    db: Database[Doc], monkeypatch: pytest.MonkeyPatch
) -> None:
    _store(db, [E1])
    _store(db, [E2], PERSISTED)
    _store(db, [E3], CLAIMED)
    for chunk in (1, 1_000):  # found in a later chunk, and within the first
        monkeypatch.setattr(ls, "FETCH_CHUNK", chunk)
        found = _load(db)()
        assert (found.done, found.entries) == (1, 3)
        assert set(found.not_done) == {E2.event_id, E3.event_id}
        assert found.latest == {M: live_fields(E1)}
        assert found.newest_ms == {M: int(live_fields(E3)["ts_ms"])}


def test_expected_state_without_any_done_reading(db: Database[Doc]) -> None:
    _store(db, [E1], PERSISTED)
    found = _load(db)()
    assert found.latest == {} and set(found.newest_ms) == {M}


def test_expected_state_uses_the_canonical_copy(db: Database[Doc]) -> None:
    _store(db, [E1])
    db[ms.READINGS].insert_one({**reading_document(E1, 2), "TP2": 9.0})
    db[ms.READINGS].insert_one({**reading_document(E1, 1), "TP2": 9.5})  # same token, later _id
    found = _load(db)()
    assert found.done == 1
    assert found.latest == {M: live_fields(E1)}


def test_expected_state_covers_every_machine(db: Database[Doc]) -> None:
    other = _event(9, "SECOND")
    _store(db, [E1, E2, other])
    assert _load(db)().latest == {M: live_fields(E2), "SECOND": live_fields(other)}


# ------------------------------------------------------------------ drift check


def test_the_check_matches_what_the_apply_script_wrote(db: Database[Doc], redis: Redis) -> None:
    _store(db, [E1, E2])
    rs.RedisLiveState(redis).apply([E1, E2])
    before = _dump(redis)
    assert ls.check(redis, _load(db)).drift == ()
    assert _dump(redis) == before


def test_the_check_reports_drift_and_changes_nothing(db: Database[Doc], redis: Redis) -> None:
    _store(db, [E1, E2])
    assert len(ls.check(redis, _load(db)).drift) == 2  # empty Redis: counter and latest
    assert redis.dbsize() == 0

    rs.RedisLiveState(redis).apply([E1, E2])
    redis.incr("v1:dashboard:total_events")
    redis.hset(f"v1:machine:{M}:latest_reading", "TP2", "9.9")
    before = _dump(redis)
    drift = ls.check(redis, _load(db)).drift
    assert len(drift) == 2 and "above" in drift[0] and "in TP2" in drift[1]
    assert _dump(redis) == before


def test_wrong_key_types_are_drift_not_a_crash(db: Database[Doc], redis: Redis) -> None:
    _store(db, [E1])
    redis.hset("v1:dashboard:total_events", "a", "b")
    redis.set(f"v1:machine:{M}:latest_reading", "x")
    drift = ls.check(redis, _load(db)).drift
    assert len(drift) == 2 and "not an integer" in drift[0] and "unreadable" in drift[1]


def test_a_version_switch_during_the_check_stops_it(db: Database[Doc], redis: Redis) -> None:
    def load() -> ls.Expected:
        redis.set(ls.VERSION_KEY, "2")
        return _load(db)()

    with pytest.raises(FatalError, match="run it again"):
        ls.check(redis, load)


# ------------------------------------------------------------------ rebuild


def test_rebuild_from_an_empty_redis(db: Database[Doc], redis: Redis) -> None:
    _store(db, [E1, E2])
    assert ls.rebuild(redis, TEST_DB, _load(db)) == ls.Snapshot(1, "none", {})
    assert _dump(redis) == {
        b"state:version": b"2",
        b"v2:dashboard:total_events": b"2",
        f"v2:machine:{M}:latest_reading".encode(): {
            k.encode(): v.encode() for k, v in live_fields(E2).items()
        },
    }
    assert ls.check(redis, _load(db)).drift == ()


def test_rebuild_of_a_wrong_state_switches_and_expires_the_old_keys(
    db: Database[Doc], redis: Redis
) -> None:
    _store(db, [E1, E2])
    rs.RedisLiveState(redis).apply([E1, E3])  # E3 is unknown to MongoDB, E2 was never applied
    redis.set("v1:dashboard:last_update", "1234")
    redis.set("v2:machine:STALE:latest_reading", "left over")
    ls.rebuild(redis, TEST_DB, _load(db))

    assert redis.get("state:version") == b"2"
    assert redis.get("v2:dashboard:last_update") == b"1234"
    assert not redis.exists("v2:machine:STALE:latest_reading", f"v2:machine:{M}:status")
    assert redis.ttl("v2:dashboard:total_events") == -1
    for key in redis.keys("v1:*"):
        assert 0 < redis.ttl(key) <= ls.OLD_STATE_TTL_S
    assert ls.check(redis, _load(db)).drift == ()

    ls.rebuild(redis, TEST_DB, _load(db))  # again, from a correct state
    assert redis.get("state:version") == b"3"
    assert redis.get("v3:dashboard:total_events") == b"2"
    assert ls.check(redis, _load(db)).drift == ()


def test_rebuild_repairs_keys_of_the_wrong_type(db: Database[Doc], redis: Redis) -> None:
    _store(db, [E1])
    redis.hset("v1:dashboard:total_events", "a", "b")
    redis.hset("v1:dashboard:last_update", "a", "b")
    redis.set(f"v1:machine:{M}:latest_reading", "x")
    ls.rebuild(redis, TEST_DB, _load(db))
    assert ls.check(redis, _load(db)).drift == ()
    assert not redis.exists("v2:dashboard:last_update")


@pytest.mark.parametrize("total", [b"02", b"\xff\xfe"])
def test_rebuild_repairs_a_total_redis_cannot_increment(
    db: Database[Doc], redis: Redis, total: bytes
) -> None:
    _store(db, [E1, E2])
    rs.RedisLiveState(redis).apply([E1, E2])
    redis.set("v1:dashboard:total_events", total)
    assert any("not an integer" in d for d in ls.check(redis, _load(db)).drift)
    ls.rebuild(redis, TEST_DB, _load(db))
    assert redis.get("state:version") == b"2"
    assert redis.get("v2:dashboard:total_events") == b"2"
    assert ls.check(redis, _load(db)).drift == ()


def test_rebuild_of_an_empty_database(db: Database[Doc], redis: Redis) -> None:
    ls.rebuild(redis, TEST_DB, _load(db))
    assert redis.get("v2:dashboard:total_events") == b"0"
    assert ls.check(redis, _load(db)).drift == ()


@pytest.mark.parametrize("applied_before", [True, False])
def test_an_event_in_flight_is_counted_once_by_its_retry(
    db: Database[Doc], redis: Redis, applied_before: bool
) -> None:
    _store(db, [E1])
    _store(db, [E2], PERSISTED)
    live = rs.RedisLiveState(redis)
    live.apply([E1, E2] if applied_before else [E1])
    ls.rebuild(redis, TEST_DB, _load(db))
    assert redis.get("v2:dashboard:total_events") == b"1"
    assert not redis.exists(_marker(E2)) and redis.exists(_marker(E1))

    assert live.apply([E1, E2]) == 1  # the retry: E1 is DONE and its marker still covers it
    assert live.apply([E2]) == 0
    assert redis.get("v2:dashboard:total_events") == b"2"
    db[ms.LEDGER].update_one({"_id": E2.event_id}, {"$set": {"state": DONE}})
    assert ls.check(redis, _load(db)).drift == ()


@pytest.mark.parametrize("when", ["before", "during"])
def test_a_connected_processor_refuses_the_rebuild(
    db: Database[Doc], redis: Redis, when: str
) -> None:
    _store(db, [E1])
    processor = rs.make_client(_settings())

    def load() -> ls.Expected:
        assert when == "during", "refused before reading MongoDB"
        processor.ping()
        return _load(db)()

    try:
        if when == "before":
            processor.ping()
        with pytest.raises(FatalError, match="stop iip-processor"):
            ls.rebuild(redis, TEST_DB, load)
    finally:
        processor.close()
    assert redis.dbsize() == 0


def test_expected_state_counts_anomalies_per_machine(db: Database[Doc]) -> None:
    other = _event(9, "SIM_02")
    _flag(db, [E1, E2, other])
    db[ls.MACHINE_EVENTS].insert_one({"_id": "failure:x:1", "event_type": "failure"})
    expected = _load(db)()
    assert expected.anomalies == {M: 2, "SIM_02": 1}
    assert expected.anomaly_total == 3


def _count(redis: Redis, counts: dict[str, int], total: int) -> None:
    """What the scorer's counters hold (iip_scorer.redis_counters)."""
    for machine, n in counts.items():
        redis.set(f"v1:machine:{machine}:anomaly_count", n)
    redis.set("v1:dashboard:anomaly_count", total)


def test_the_check_compares_the_anomaly_counters(db: Database[Doc], redis: Redis) -> None:
    _store(db, [E1, E2])
    rs.RedisLiveState(redis).apply([E1, E2])
    _flag(db, [E2])
    drift = ls.check(redis, _load(db)).drift
    assert len(drift) == 2 and all("below the 1 anomaly records" in d for d in drift)
    _count(redis, {M: 1}, 1)
    assert ls.check(redis, _load(db)).drift == ()


def test_rebuild_writes_the_anomaly_counters(db: Database[Doc], redis: Redis) -> None:
    other = _event(9, "SIM_02")
    _store(db, [E1, E2])
    _flag(db, [E1, E2, other])
    _count(redis, {M: 1, "GHOST": 5}, 6)
    redis.set(f"applied:anomaly:{E1.event_id}", "1")
    assert ls.check(redis, _load(db)).drift != ()
    ls.rebuild(redis, TEST_DB, _load(db))
    assert redis.get("v2:dashboard:anomaly_count") == b"3"
    assert redis.get(f"v2:machine:{M}:anomaly_count") == b"2"
    assert redis.get("v2:machine:SIM_02:anomaly_count") == b"1"
    assert not redis.exists("v2:machine:GHOST:anomaly_count")
    for key in ("v1:dashboard:anomaly_count", "v1:machine:GHOST:anomaly_count"):
        assert 0 < redis.ttl(key) <= ls.OLD_STATE_TTL_S
    assert redis.exists(f"applied:anomaly:{E1.event_id}")  # still covers the stored anomaly
    assert ls.check(redis, _load(db)).drift == ()


def test_rebuild_without_anomalies_writes_no_counter(db: Database[Doc], redis: Redis) -> None:
    _store(db, [E1])
    ls.rebuild(redis, TEST_DB, _load(db))
    assert not redis.keys("v2:*anomaly_count")


def test_a_connected_scorer_refuses_the_rebuild(db: Database[Doc], redis: Redis) -> None:
    scorer = rs.make_client(_settings(), rs.SCORER_CLIENT)
    try:
        scorer.ping()
        with pytest.raises(FatalError, match="stop iip-scorer"):
            ls.rebuild(redis, TEST_DB, _load(db))
    finally:
        scorer.close()
    assert redis.dbsize() == 0


def test_an_anomaly_counted_during_the_rebuild_refuses_the_switch(
    db: Database[Doc], redis: Redis
) -> None:
    def load() -> ls.Expected:
        redis.incr("v1:dashboard:anomaly_count")
        return _load(db)()

    with pytest.raises(FatalError, match="changed during the rebuild"):
        ls.rebuild(redis, TEST_DB, load)
    assert redis.get(ls.VERSION_KEY) is None


@pytest.mark.parametrize("change", ["total", "version"])
def test_a_change_during_the_rebuild_refuses_the_switch(
    db: Database[Doc], redis: Redis, change: str
) -> None:
    _store(db, [E1])
    _store(db, [E2], PERSISTED)
    rs.RedisLiveState(redis).apply([E1, E2])
    states: list[dict[bytes | str, object]] = []

    def load() -> ls.Expected:
        if change == "total":
            redis.incr("v1:dashboard:total_events")
        else:
            redis.set(ls.VERSION_KEY, "7")
        states.append(_dump(redis))
        return _load(db)()

    with pytest.raises(FatalError, match="changed during the rebuild"):
        ls.rebuild(redis, TEST_DB, load)
    assert [_dump(redis)] == states


@pytest.mark.parametrize("switched", [True, False])
def test_a_timeout_during_the_switch_is_an_unknown_outcome(
    db: Database[Doc], redis: Redis, monkeypatch: pytest.MonkeyPatch, switched: bool
) -> None:
    _store(db, [E1, E2])
    run = redis.eval

    def lost_reply(*args: Any) -> None:
        if switched:
            assert run(*args) == 1
        raise RedisTimeoutError("Timeout reading from socket")

    with monkeypatch.context() as patch:
        patch.setattr(redis, "eval", lost_reply)
        with pytest.raises(FatalError, match=r"unknown outcome .* run iip-live-state"):
            ls.rebuild(redis, TEST_DB, _load(db))
    assert bool(ls.check(redis, _load(db)).drift) is not switched  # the check tells which

    ls.rebuild(redis, TEST_DB, _load(db))
    assert ls.check(redis, _load(db)).drift == ()


def test_a_full_redis_refuses_the_switch(
    db: Database[Doc], redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    _store(db, [E1, E2])
    run = redis.eval

    def full(*_args: Any) -> object:
        # The server sends a real `-OOM` reply, so the client's own parsing is covered (F-10).
        return run("return redis.error_reply('OOM command not allowed')", 0)

    with monkeypatch.context() as patch:
        patch.setattr(redis, "eval", full)
        with pytest.raises(FatalError, match=r"Redis is full .* nothing was changed"):
            ls.rebuild(redis, TEST_DB, _load(db))
    assert redis.dbsize() == 0

    ls.rebuild(redis, TEST_DB, _load(db))
    assert ls.check(redis, _load(db)).drift == ()


def test_an_invalid_state_version_refuses_the_rebuild(db: Database[Doc], redis: Redis) -> None:
    redis.set(ls.VERSION_KEY, "two")
    with pytest.raises(FatalError, match="not a positive integer"):
        ls.rebuild(redis, TEST_DB, _load(db))
    assert _dump(redis) == {b"state:version": b"two"}


# ------------------------------------------------------------------ CLI


def test_cli_reports_drift_rebuilds_and_then_matches(
    db: Database[Doc],
    redis: Redis,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    settings = _settings()  # database 15, never the CLI's default database 0
    monkeypatch.setattr(rs, "settings_from_env", lambda _env: settings)
    env = {**os.environ, "MONGO_DATABASE": db.name}
    _store(db, [E1, E2])

    with caplog.at_level("INFO"):
        assert cli_live_state.main([], env) == 3
        assert "version=1 redis_total=0 done=2 not_done=0 machines=1 drift=2" in caplog.text
        assert redis.dbsize() == 0
        assert cli_live_state.main(["--rebuild"], env) == 0
        assert "version=2 redis_total=2 done=2" in caplog.text
        assert "drift=0 previous_version=1 previous_total=0" in caplog.text
        assert cli_live_state.main([], env) == 0
        processor = rs.make_client(settings)
        processor.ping()
        try:
            assert cli_live_state.main(["--rebuild"], env) == 1
        finally:
            processor.close()
    assert "stop iip-processor" in caplog.text
    assert redis.get(ls.VERSION_KEY) == b"2"
    assert os.environ["MONGO_ROOT_PASSWORD"] not in caplog.text

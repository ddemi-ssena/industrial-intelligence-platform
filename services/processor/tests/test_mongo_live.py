"""Live checks of `MongoReadings` against a real MongoDB, in a throwaway database.

Skipped unless MongoDB credentials are in the environment; run them with
`uv run --env-file .env pytest services/processor` while the core profile is up. Each test
gets an `iip_test_<hex>` database whose `ingest_ledger` validator and `sensor_readings` time
series options are copied from the live database that `mongo-init` created, and which is
dropped afterwards. The live database itself is only read. The reconciliation section seeds one
identical group with a same-token tie plus higher-token copies, one conflict group, one clean
event and one DONE ledger entry without any copy.
"""

import json
import os
import uuid
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from iip_core import events as ev
from iip_core.processing import dq_entry, reading_document
from iip_processor import cli_reconcile
from iip_processor import loop as lp
from iip_processor import mongo_store as ms
from iip_processor import reconcile as rc
from iip_processor.persistence import CLAIMED, DONE, PERSISTED, Claim, LedgerStore
from pymongo import MongoClient
from pymongo.database import Database

pytestmark = pytest.mark.skipif(
    not os.environ.get("MONGO_ROOT_PASSWORD"),
    reason="MongoDB credentials not set; run with `uv run --env-file .env pytest`",
)

A = "live:1:aaaaaaaa"
B = "live:2:bbbbbbbb"
Doc = dict[str, Any]


class _NoLive:
    """Redis is not under test here (see test_redis_live.py): nothing is applied."""

    def apply(self, events: Sequence[ev.SensorEvent]) -> int:
        return 0


NO_LIVE = _NoLive()


def _event(second: int) -> ev.SensorEvent:
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 0)  # integer analogs on purpose
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1.0))
    return ev.build_event(f"2020-03-01 00:00:{second:02d}", values)


@pytest.fixture(scope="module")
def client() -> Iterator[MongoClient[Doc]]:
    settings = ms.settings_from_env(os.environ)
    mongo = ms.make_client(settings)
    try:
        ms.check_mongo(mongo, settings)
    except ms.StartupError as exc:
        pytest.fail(f"credentials are set but MongoDB is unusable: {exc}")
    yield mongo
    mongo.close()


def _options(live: Database[Doc], name: str) -> Doc:
    found = list(live.list_collections(filter={"name": name}))
    if not found:
        pytest.skip(f"{live.name}.{name} missing; run `docker compose --profile core up -d`")
    options: Doc = found[0]["options"]
    return options


@pytest.fixture
def db(client: MongoClient[Doc]) -> Iterator[Database[Doc]]:
    live = client[ms.settings_from_env(os.environ).database]
    ledger_options = _options(live, ms.LEDGER)
    readings_options = _options(live, ms.READINGS)
    name = f"iip_test_{uuid.uuid4().hex[:12]}"
    assert name != live.name
    scratch = client[name]
    try:
        scratch.create_collection(
            ms.LEDGER,
            validator=ledger_options["validator"],
            validationLevel=ledger_options["validationLevel"],
            validationAction=ledger_options["validationAction"],
        )
        scratch.create_collection(ms.READINGS, timeseries=readings_options["timeseries"])
        scratch[ms.READINGS].create_index("event_id")
        yield scratch
    finally:
        client.drop_database(name)


def _backend(db: Database[Doc]) -> ms.MongoReadings:
    return ms.MongoReadings(db[ms.LEDGER], db[ms.READINGS])


def test_fresh_claim_creates_a_valid_entry_with_token_one(db: Database[Doc]) -> None:
    event_id = _event(0).event_id
    [(key, claim)] = _backend(db).claim([event_id], A).items()

    assert (key, claim) == (event_id, Claim(CLAIMED, A, 1, fresh=True))
    entry = db[ms.LEDGER].find_one({"_id": event_id})
    assert entry is not None
    assert set(entry) == {"_id", "state", "owner", "token", "lease_until", "persisted_token"}
    assert entry["persisted_token"] is None
    now = datetime.now(UTC)
    assert now + timedelta(seconds=50) < entry["lease_until"] < now + timedelta(seconds=70)


def test_live_foreign_lease_is_not_claimable_but_the_holder_can_reclaim(db: Database[Doc]) -> None:
    backend = _backend(db)
    event_id = _event(0).event_id
    backend.claim([event_id], A)

    assert backend.claim([event_id], B) == {event_id: Claim(CLAIMED, A, 1)}
    assert backend.claim([event_id], A) == {event_id: Claim(CLAIMED, A, 2)}


def test_expired_lease_is_taken_over_with_the_next_token(db: Database[Doc]) -> None:
    backend = _backend(db)
    event_id = _event(0).event_id
    backend.claim([event_id], A)
    past = datetime.now(UTC) - timedelta(seconds=1)
    db[ms.LEDGER].update_one({"_id": event_id}, {"$set": {"lease_until": past}})

    assert backend.claim([event_id], B) == {event_id: Claim(CLAIMED, B, 2)}


def test_done_is_never_reclaimed_and_stale_claims_are_fenced(db: Database[Doc]) -> None:
    backend = _backend(db)
    first, second = _event(0).event_id, _event(10).event_id
    claims = backend.claim([first, second], A)
    stale = {second: claims[second]}
    db[ms.LEDGER].update_one(
        {"_id": second}, {"$set": {"lease_until": datetime.now(UTC) - timedelta(seconds=1)}}
    )
    taken = backend.claim([second], B)

    assert backend.mark_persisted(stale) == set()  # A's token 1 no longer matches
    assert backend.mark_persisted({first: claims[first], **taken}) == {first, second}
    assert backend.mark_done({first: claims[first], **taken}) == {first, second}
    db[ms.LEDGER].update_many({}, {"$set": {"lease_until": datetime.now(UTC) - timedelta(days=1)}})

    again = backend.claim([first, second], B)
    assert again == {first: Claim(DONE, A, 1), second: Claim(DONE, B, 2)}
    entry = db[ms.LEDGER].find_one({"_id": second})
    assert entry is not None and entry["persisted_token"] == 2


def test_inserted_readings_match_the_documented_shape(db: Database[Doc]) -> None:
    backend = _backend(db)
    event = _event(0)
    backend.insert([reading_document(event, 1)])

    assert backend.existing([event.event_id, _event(10).event_id]) == {event.event_id}
    [stored] = db[ms.READINGS].find({}, {"_id": 0})
    assert stored == reading_document(event, 1)
    assert all(type(stored[n]) is float for n in ev.ANALOG_SENSORS)
    assert all(type(stored[n]) is int for n in ev.DIGITAL_SENSORS)
    types = db[ms.READINGS].aggregate(
        [{"$project": {"_id": 0, **{n: {"$type": f"${n}"} for n in ev.SENSOR_NAMES}}}]
    )
    [bson_types] = list(types)
    assert {bson_types[n] for n in ev.ANALOG_SENSORS} == {"double"}
    assert {bson_types[n] for n in ev.DIGITAL_SENSORS} == {"int"}


def test_ledger_store_end_to_end_and_redelivery(db: Database[Doc]) -> None:
    events = [_event(0), _event(10), _event(20)]
    store = LedgerStore(_backend(db), A, NO_LIVE)

    assert store.persist(events) == lp.PersistResult(inserted=3)
    assert LedgerStore(_backend(db), B, NO_LIVE).persist(events) == lp.PersistResult(already_done=3)
    assert db[ms.READINGS].count_documents({}) == 3
    assert {e["state"] for e in db[ms.LEDGER].find()} == {DONE}


def test_validator_rejection_is_fatal(db: Database[Doc]) -> None:
    with pytest.raises(lp.FatalError, match=r"claim failed.*code 121") as failure:
        _backend(db).claim(["not-an-event-id"], A)  # `_id` pattern violation
    assert "not-an-event-id" not in str(failure.value)


def test_a_refused_dlq_record_is_not_in_the_error(db: Database[Doc]) -> None:
    logs = db.create_collection(ms.COLLECTION, validator={"never": {"$exists": True}})
    record = b'{"stage":"producer","issues":[],"x":"SECRET-VALUE"}'
    with pytest.raises(lp.FatalError, match="write failed: code 121") as failure:
        ms.MongoStore(logs).write([lp.DqWrite(dq_entry(record), 0, 0)])
    assert "SECRET-VALUE" not in str(failure.value)


def test_dlq_records_at_and_beyond_the_storage_limits_are_stored(
    client: MongoClient[Doc], db: Database[Doc]
) -> None:
    live = client[ms.settings_from_env(os.environ).database]
    options = _options(live, ms.COLLECTION)
    logs = db.create_collection(ms.COLLECTION, validator=options["validator"])
    prefix = b'{"stage":"producer","issues":[],"x":'
    values = {
        "deepest document": prefix + b"[" * 49 + b"]" * 49 + b"}",
        "too deep": prefix + b"[" * 50 + b"]" * 50 + b"}",
        "nul in a key": prefix + b'{"a\\u0000b":1}}',
        "beyond 64 bits": prefix + b"9223372036854775808}",
        "surrogate": prefix + b'"\\ud800"}',
    }
    entries = {name: dq_entry(value) for name, value in values.items()}
    ms.MongoStore(logs).write([lp.DqWrite(e, 0, i) for i, e in enumerate(entries.values())])

    stored = {d["_id"]: d for d in logs.find()}
    assert stored[entries["deepest document"].id]["record"] == json.loads(
        values["deepest document"]
    )
    for name in list(values)[1:]:
        assert stored[entries[name].id]["record_text"] == values[name].decode()


def test_marks_check_state_and_token(db: Database[Doc]) -> None:
    backend = _backend(db)
    event_id = _event(0).event_id
    claims = backend.claim([event_id], A)
    assert backend.mark_persisted(claims) == {event_id}
    entry = db[ms.LEDGER].find_one({"_id": event_id})
    assert entry is not None and entry["state"] == PERSISTED


def test_crash_after_insert_then_same_owner_retry_adds_no_copy(db: Database[Doc]) -> None:
    backend = _backend(db)
    events = [_event(0), _event(10)]
    claims = backend.claim([e.event_id for e in events], A)
    backend.insert([reading_document(e, claims[e.event_id].token) for e in events])
    # The process "dies" here: copies exist, the ledger still says CLAIMED.

    assert LedgerStore(backend, A, NO_LIVE).persist(events) == lp.PersistResult(skipped_existing=2)
    assert db[ms.READINGS].count_documents({}) == 2
    assert {(e["state"], e["token"]) for e in db[ms.LEDGER].find()} == {(DONE, 2)}


def test_crash_after_claim_then_takeover_after_lease_expiry(db: Database[Doc]) -> None:
    backend = _backend(db)
    events = [_event(0), _event(10)]
    backend.claim([e.event_id for e in events], A)  # A dies before inserting

    with pytest.raises(lp.TransientError, match=f"by {A}"):
        LedgerStore(backend, B, NO_LIVE).persist(events)
    db[ms.LEDGER].update_many(
        {}, {"$set": {"lease_until": datetime.now(UTC) - timedelta(seconds=1)}}
    )

    assert LedgerStore(backend, B, NO_LIVE).persist(events) == lp.PersistResult(inserted=2)
    copies = list(db[ms.READINGS].find({}, {"_id": 0, "token": 1}))
    assert copies == [{"token": 2}, {"token": 2}]
    assert {(e["state"], e["owner"]) for e in db[ms.LEDGER].find()} == {(DONE, B)}


def test_released_claim_is_claimable_by_another_owner_at_once(db: Database[Doc]) -> None:
    backend = _backend(db)
    first, second = _event(0).event_id, _event(10).event_id
    claims = backend.claim([first, second], A)
    backend.claim([second], B)  # still A's live lease: unchanged

    backend.release({first: claims[first], second: Claim(CLAIMED, B, 1)})  # B's is stale

    assert backend.claim([first, second], B) == {
        first: Claim(CLAIMED, B, 2),
        second: Claim(CLAIMED, A, 1),
    }


# ------------------------------------------------------------------ reconciliation


def _rc_event(second: int) -> ev.SensorEvent:
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 3.25)
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 0.0))
    return ev.build_event(f"2020-05-01 00:00:{second:02d}", values)


DUP, CONFLICTED, CLEAN, LOST = _rc_event(0), _rc_event(10), _rc_event(20), _rc_event(30)


def _seed(db: Database[Doc]) -> None:
    docs = [reading_document(DUP, t) for t in (2, 1, 2, 1)]  # tie on token 1, two token 2
    docs += [reading_document(CONFLICTED, 1), {**reading_document(CONFLICTED, 2), "TP2": 9.5}]
    docs.append(reading_document(CLEAN, 1))
    db[ms.READINGS].insert_many(docs)
    lease = datetime(2026, 1, 1, tzinfo=UTC)
    db[ms.LEDGER].insert_many(
        [
            {"_id": e.event_id, "state": "DONE", "owner": "o", "token": 1, "lease_until": lease}
            for e in (DUP, CLEAN, LOST)
        ]
    )


def _ids(db: Database[Doc], event: ev.SensorEvent) -> list[tuple[Any, int]]:
    return sorted(
        (d["_id"], d["token"]) for d in db[ms.READINGS].find({"event_id": event.event_id})
    )


def test_detection_classifies_groups_and_finds_done_without_copy(db: Database[Doc]) -> None:
    _seed(db)
    readings = db[ms.READINGS]

    assert rc.totals(readings) == rc.Totals(readings=7, distinct_event_ids=3)
    groups = rc.find_groups(readings)
    assert [(g.event_id, g.kind, g.tokens) for g in groups] == sorted(
        [(DUP.event_id, rc.IDENTICAL, [1, 1, 2, 2]), (CONFLICTED.event_id, rc.CONFLICT, [1, 2])]
    )
    assert rc.done_without_copy(db[ms.LEDGER], readings) == 1
    assert readings.count_documents({}) == 7  # detection wrote nothing


def test_repair_keeps_only_the_canonical_copy_including_a_same_token_tie(
    db: Database[Doc],
) -> None:
    _seed(db)
    readings = db[ms.READINGS]
    before = _ids(db, DUP)
    canonical_id = min(i for i, token in before if token == 1)

    result = rc.repair(readings, rc.find_groups(readings))

    # 2 by {event_id, token: 2}, 1 by {event_id, token: 1, _id}: `_id` deletes work on 8.0.40
    assert result == rc.RepairResult(deleted=3, verified_groups=1)
    assert _ids(db, DUP) == [(canonical_id, 1)]
    assert len(_ids(db, CONFLICTED)) == 2 and len(_ids(db, CLEAN)) == 1

    again = rc.find_groups(readings)
    assert [g.kind for g in again] == [rc.CONFLICT]
    assert rc.repair(readings, again) == rc.RepairResult()


@pytest.mark.parametrize("late_token", [7, 2])  # a new token, and one already planned (F-06)
def test_a_copy_arriving_after_the_plan_is_kept(db: Database[Doc], late_token: int) -> None:
    _seed(db)
    readings = db[ms.READINGS]
    groups = rc.find_groups(readings)
    readings.insert_one(reading_document(DUP, late_token))  # a late write lands mid-run

    result = rc.repair(readings, groups)

    assert (result.deleted, result.verified_groups, result.unverified_groups) == (3, 0, 1)
    assert [t for _, t in _ids(db, DUP)] == [1, late_token]


def test_cli_reports_repairs_and_then_reports_clean(
    db: Database[Doc], caplog: pytest.LogCaptureFixture
) -> None:
    _seed(db)
    db[ms.READINGS].delete_many({"event_id": CONFLICTED.event_id, "TP2": 9.5})  # drop the conflict
    db[ms.LEDGER].delete_one({"_id": LOST.event_id})
    env = {**os.environ, "MONGO_DATABASE": db.name}

    with caplog.at_level("INFO"):
        assert cli_reconcile.main([], env) == 0
    assert f"database={db.name} readings=6 distinct_event_ids=3 duplicate_groups=1" in caplog.text
    assert "identical=1 conflict=0 extra_copies=3 done_without_copy=0" in caplog.text
    assert f"event_id={DUP.event_id} kind=identical tokens=[1, 1, 2, 2]" in caplog.text
    assert db[ms.READINGS].count_documents({}) == 6  # report mode wrote nothing

    caplog.clear()
    with caplog.at_level("INFO"):
        assert cli_reconcile.main(["--repair"], env) == 0
    assert "repaired_groups=1 deleted=3 verified_groups=1 unverified_groups=0" in caplog.text

    caplog.clear()
    with caplog.at_level("INFO"):
        assert cli_reconcile.main([], env) == 0
    assert "readings=3 distinct_event_ids=3 duplicate_groups=0" in caplog.text
    assert os.environ["MONGO_ROOT_PASSWORD"] not in caplog.text


def test_cli_exits_3_for_conflicts_and_lost_events(
    db: Database[Doc], caplog: pytest.LogCaptureFixture
) -> None:
    _seed(db)
    env = {**os.environ, "MONGO_DATABASE": db.name}
    with caplog.at_level("INFO"):
        assert cli_reconcile.main(["--repair", "--limit-groups", "1"], env) == 3
    assert "conflict=1" in caplog.text and "done_without_copy=1" in caplog.text
    assert "repaired_groups=1 deleted=3" in caplog.text
    assert len(_ids(db, CONFLICTED)) == 2

"""Live checks of `MongoReadings` against a real MongoDB, in a throwaway database.

Skipped unless MongoDB credentials are in the environment; run them with
`uv run --env-file .env pytest services/processor` while the core profile is up. Each test gets
an `iip_test_<hex>` database whose `ingest_ledger` validator and `sensor_readings` time series
options are copied from the live database that `mongo-init` created, and which is dropped
afterwards. The live database itself is only read.
"""

import os
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from iip_core import events as ev
from iip_core.processing import reading_document
from iip_processor import loop as lp
from iip_processor import mongo_store as ms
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
    store = LedgerStore(_backend(db), A)

    assert store.persist(events) == lp.PersistResult(inserted=3)
    assert LedgerStore(_backend(db), B).persist(events) == lp.PersistResult(already_done=3)
    assert db[ms.READINGS].count_documents({}) == 3
    assert {e["state"] for e in db[ms.LEDGER].find()} == {DONE}


def test_validator_rejection_is_fatal(db: Database[Doc]) -> None:
    with pytest.raises(lp.FatalError, match="claim failed"):
        _backend(db).claim(["not-an-event-id"], A)  # `_id` pattern violation (code 121)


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

    assert LedgerStore(backend, A).persist(events) == lp.PersistResult(skipped_existing=2)
    assert db[ms.READINGS].count_documents({}) == 2
    assert {(e["state"], e["token"]) for e in db[ms.LEDGER].find()} == {(DONE, 2)}


def test_crash_after_claim_then_takeover_after_lease_expiry(db: Database[Doc]) -> None:
    backend = _backend(db)
    events = [_event(0), _event(10)]
    backend.claim([e.event_id for e in events], A)  # A dies before inserting

    with pytest.raises(lp.TransientError, match=f"by {A}"):
        LedgerStore(backend, B).persist(events)
    db[ms.LEDGER].update_many(
        {}, {"$set": {"lease_until": datetime.now(UTC) - timedelta(seconds=1)}}
    )

    assert LedgerStore(backend, B).persist(events) == lp.PersistResult(inserted=2)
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

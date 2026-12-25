"""Live checks of `machine_events` and `iip-load-events` against a real MongoDB.

Skipped unless MongoDB credentials are in the environment; run them with
`uv run --env-file .env pytest services/processor` while the core profile is up. Each test gets
an `iip_test_<hex>` database whose `machine_events` validator is copied from the database that
`mongo-init` set up (`MONGO_DATABASE`), and which is dropped afterwards. That database is only
read.
"""

import os
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from iip_core import events as ev
from iip_core.anomalies import anomaly_document
from iip_processor import cli_load_events as le
from iip_processor import mongo_store as ms
from pymongo.database import Database
from pymongo.errors import WriteError

pytestmark = pytest.mark.skipif(
    not os.environ.get("MONGO_ROOT_PASSWORD"),
    reason="MongoDB credentials not set; run with `uv run --env-file .env pytest`",
)

COMMITTED = Path(__file__).parents[3] / "data" / "reference" / "failure_intervals.csv"
Doc = dict[str, Any]


@pytest.fixture
def db() -> Iterator[Database[Doc]]:
    settings = ms.settings_from_env(os.environ)
    client = ms.make_client(settings)
    name = f"iip_test_{uuid.uuid4().hex[:12]}"
    assert name != settings.database
    try:
        ms.check_mongo(client, settings)
        found = list(client[settings.database].list_collections(filter={"name": le.COLLECTION}))
        if not found:
            pytest.skip(
                f"{settings.database}.{le.COLLECTION} missing; re-run "
                "`docker compose --profile core up -d mongo-init`"
            )
        options = found[0]["options"]
        client[name].create_collection(
            le.COLLECTION,
            validator=options["validator"],
            validationLevel=options["validationLevel"],
            validationAction=options["validationAction"],
        )
        yield client[name]
    finally:
        client.drop_database(name)
        client.close()


def _record() -> Doc:
    return le.read_records(COMMITTED)[0]


def test_the_validator_accepts_a_built_record(db: Database[Doc]) -> None:
    record = _record()
    db[le.COLLECTION].insert_one(record)
    assert db[le.COLLECTION].find_one({"_id": record["_id"]}) == record


@pytest.mark.parametrize(
    "change",
    [
        {"event_type": "anomaly"},
        {"severity": None},  # removed below
        {"extra": 1},
        {"end": "2020-04-18T23:59:00Z"},
        {"failure_type": "Air leak"},
        {"_id": "failure:x:0"},
        {"source": {**_record()["source"], "row": "1"}},
        {"source": {**_record()["source"], "note": ""}},
    ],
)
def test_the_validator_rejects_a_bad_record(db: Database[Doc], change: Doc) -> None:
    record = {**_record(), **change}
    if change == {"severity": None}:
        del record["severity"]
    with pytest.raises(WriteError) as error:
        db[le.COLLECTION].insert_one(record)
    assert error.value.code == 121


def _anomaly() -> Doc:
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 1.5)
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1))
    event = ev.build_event("2020-04-18 00:00:01", values)
    return anomaly_document(event, 0.75, "iip_anomaly_detector", "1")


def test_the_validator_accepts_an_anomaly_next_to_a_failure(db: Database[Doc]) -> None:
    db[le.COLLECTION].insert_many([_record(), _anomaly()])
    assert db[le.COLLECTION].find_one({"event_type": "anomaly"}) == _anomaly()


@pytest.mark.parametrize(
    "change",
    [
        {"extra": 1},
        {"event_type": "failure"},
        {"_id": "anomaly:x"},
        {"score": 1},  # an int, not a double
        {"model_version": ""},
        {"start": datetime(2020, 4, 18, tzinfo=UTC)},  # a failure field
        {"sensor_data": {**_anomaly()["sensor_data"], "COMP": 2}},
        {"sensor_data": {**_anomaly()["sensor_data"], "TP2": "1.5"}},
        {"sensor_data": {**_anomaly()["sensor_data"], "extra": 1.0}},
    ],
)
def test_the_validator_rejects_a_bad_anomaly(db: Database[Doc], change: Doc) -> None:
    with pytest.raises(WriteError) as error:
        db[le.COLLECTION].insert_one({**_anomaly(), **change})
    assert error.value.code == 121


def test_cli_loads_then_reports_unchanged_updated_and_stale(
    db: Database[Doc], caplog: pytest.LogCaptureFixture
) -> None:
    env = {**os.environ, "MONGO_DATABASE": db.name}
    events = db[le.COLLECTION]
    with caplog.at_level("INFO"):
        assert le.main(["--file", str(COMMITTED)], env) == 0
        assert "records=4 inserted=4 updated=0 unchanged=0 stale=0" in caplog.text
        assert events.count_documents({}) == 4
        assert events.find_one({"_id": _record()["_id"]})["start"] == datetime(  # type: ignore[index]
            2020, 4, 18, tzinfo=UTC
        )

        assert le.main(["--file", str(COMMITTED)], env) == 0
        assert "records=4 inserted=0 updated=0 unchanged=4 stale=0" in caplog.text

        events.update_one({"_id": _record()["_id"]}, {"$set": {"severity": "low"}})
        stale = {**_record(), "_id": "failure:OTHER:9"}
        events.insert_one(stale)
        assert le.main(["--file", str(COMMITTED)], env) == 3
        assert "inserted=0 updated=1 unchanged=3 stale=1" in caplog.text
        assert "stale: failure:OTHER:9" in caplog.text
    assert events.count_documents({}) == 5  # nothing deleted
    assert events.find_one({"_id": _record()["_id"]}) == _record()
    assert os.environ["MONGO_ROOT_PASSWORD"] not in caplog.text


def test_cli_reports_a_validator_rejection(
    db: Database[Doc], tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    db.command(
        "collMod",
        le.COLLECTION,
        validator={"$jsonSchema": {"bsonType": "object", "required": ["never"]}},
    )
    env = {**os.environ, "MONGO_DATABASE": db.name}
    assert le.main(["--file", str(COMMITTED)], env) == 1
    assert "machine_events rejected a record (code 121)" in caplog.text
    assert "Traceback" not in caplog.text

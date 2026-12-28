"""End to end against real containers: producer -> Kafka -> processor -> MongoDB and Redis -> API ->
dashboard proxy.

Skipped unless `IIP_E2E=1`. The topic names and the consumer group are fixed, so this test writes to
the real topics of the stack it is pointed at: use a throwaway compose project (README.md, "Tests
and CI"). It refuses to start when the stack already holds data, and it deletes nothing; remove the
whole project afterwards."""

import json
import math
import os
import subprocess
import sys
import time
import urllib.request
from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from confluent_kafka import Consumer, TopicPartition
from iip_core.events import (
    ANALOG_SENSORS,
    DEFAULT_MACHINE_ID,
    DIGITAL_SENSORS,
    event_id,
    source_literal,
    wire_timestamp,
)
from iip_dataset import schema
from iip_dataset.load import write_parquet
from iip_processor import kafka_io, mongo_store, redis_state
from iip_processor.loop import TOPIC_DLQ, TOPIC_PROCESSED, TOPIC_RAW
from iip_processor.persistence import DONE
from pymongo.database import Database

pytestmark = pytest.mark.skipif(
    os.environ.get("IIP_E2E") != "1",
    reason='IIP_E2E=1 not set; needs a throwaway stack, see README.md "Tests and CI"',
)

VALID = 50
START = datetime(2020, 3, 1)
STEP = timedelta(seconds=10)
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
API = f"http://127.0.0.1:{os.environ.get('API_PORT', '8100')}"
DASHBOARD = f"http://127.0.0.1:{os.environ.get('FRONTEND_PORT', '8090')}"
DEADLINE_S = 60.0


def _write_rows(path: Path, *, with_invalid: bool) -> None:
    """`VALID` rows 10 s apart, and optionally one more whose digital signal is not 0 or 1.
    The analog values stay inside the processor's range checks."""
    count = VALID + with_invalid
    times = [START + i * STEP for i in range(count)]
    data: dict[str, Any] = {
        schema.INDEX_COLUMN: range(count),
        schema.TIMESTAMP_COLUMN: [source_literal(t) for t in times],
        schema.TIMESTAMP_PARSED_COLUMN: pd.Series(times, dtype="datetime64[ns]"),
        **{name: [i / 10 for i in range(count)] for name in ANALOG_SENSORS},
        **{name: [float(i % 2) for i in range(count)] for name in DIGITAL_SENSORS},
    }
    if with_invalid:
        data["COMP"][VALID] = 0.5
    write_parquet(pd.DataFrame(data), path)


def _replay(parquet: Path) -> None:
    done = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; from iip_producer.cli import main; sys.exit(main())",
            *("--speed", "max", "--bootstrap-servers", BOOTSTRAP, "--parquet", str(parquet)),
        ],
        capture_output=True,
        text=True,
        timeout=DEADLINE_S,
        check=False,
    )
    assert done.returncode == 0, done.stderr


def _publish_raw(value: bytes) -> None:
    producer = kafka_io.make_producer(BOOTSTRAP)
    producer.produce(TOPIC_RAW, key=DEFAULT_MACHINE_ID.encode(), value=value)
    assert producer.flush(DEADLINE_S) == 0


def _partitions(consumer: Consumer, topic: str) -> list[TopicPartition]:
    found = consumer.list_topics(topic, timeout=10).topics[topic].partitions
    return [TopicPartition(topic, number) for number in found]


def _bounds(consumer: Consumer, partition: TopicPartition) -> tuple[int, int]:
    low, high = consumer.get_watermark_offsets(partition, timeout=10)
    return low, high


def _message_count(consumer: Consumer, topic: str) -> int:
    bounds = [_bounds(consumer, p) for p in _partitions(consumer, topic)]
    return sum(high - low for low, high in bounds)


def _lag(consumer: Consumer, topic: str) -> dict[str, int]:
    """Messages the processor has not committed yet, per partition that has any."""
    lag = {}
    for committed in consumer.committed(_partitions(consumer, topic), timeout=10):
        low, high = _bounds(consumer, committed)
        behind = high - max(committed.offset, low)  # negative offset: nothing committed yet
        if behind:
            lag[f"{topic}[{committed.partition}]"] = behind
    return lag


def _wait_until_processed(consumer: Consumer) -> None:
    """Wait for the processor to commit everything. `sensor.raw` comes first: its offsets are
    committed only after its rejects are in `sensor.dlq`."""
    deadline = time.monotonic() + DEADLINE_S
    while lag := _lag(consumer, TOPIC_RAW) or _lag(consumer, TOPIC_DLQ):
        if time.monotonic() > deadline:
            pytest.fail(f"the processor did not catch up in {DEADLINE_S:.0f} s; lag: {lag}")
        time.sleep(0.5)


def _get(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=10) as response:
        assert response.status == 200
        body: bytes = response.read()
        return body


def _status() -> dict[str, Any]:
    found: dict[str, Any] = json.loads(_get(f"{API}/api/machines/{DEFAULT_MACHINE_ID}/status"))
    return found


@pytest.fixture(scope="module")
def db() -> Iterator[Database[dict[str, Any]]]:
    """The stack's database, after checking that the stack is new."""
    settings = mongo_store.settings_from_env(os.environ)
    client = mongo_store.make_client(settings)
    redis = redis_state.make_client(redis_state.settings_from_env(os.environ))
    try:
        database = client[settings.database]
        held = {
            name: count
            for name in (mongo_store.READINGS, mongo_store.LEDGER, mongo_store.COLLECTION)
            if (count := database[name].count_documents({}))
        }
        if keys := redis.dbsize():
            held["Redis keys"] = keys
        if held:
            pytest.fail(f"the stack is not empty ({held}); refusing to run on it")
        yield database
    finally:
        redis.close()
        client.close()


@pytest.fixture(scope="module")
def offsets(db: Database[dict[str, Any]]) -> Iterator[Consumer]:
    """Reads the offsets of the processor's group. It never subscribes, so it does not join."""
    consumer = kafka_io.make_consumer(BOOTSTRAP)
    try:
        yield consumer
    finally:
        consumer.close()


@pytest.fixture(scope="module", autouse=True)
def replayed(offsets: Consumer, tmp_path_factory: pytest.TempPathFactory) -> None:
    """50 valid rows, one row the producer rejects and one message that is not JSON."""
    parquet = tmp_path_factory.mktemp("e2e") / "rows.parquet"
    _write_rows(parquet, with_invalid=True)
    _replay(parquet)
    _publish_raw(b"{not json")
    _wait_until_processed(offsets)


def _assert_stored_once(db: Database[dict[str, Any]]) -> None:
    assert db[mongo_store.READINGS].count_documents({}) == VALID
    assert db[mongo_store.LEDGER].count_documents({}) == VALID
    assert db[mongo_store.LEDGER].count_documents({"state": DONE}) == VALID
    assert _status()["total_events"] == VALID


def test_valid_readings_are_stored_once_and_rejects_are_logged(
    db: Database[dict[str, Any]], offsets: Consumer
) -> None:
    _assert_stored_once(db)
    assert db[mongo_store.COLLECTION].count_documents({}) == 2
    assert _message_count(offsets, TOPIC_PROCESSED) == VALID


def test_the_api_serves_the_live_state_and_the_history() -> None:
    last = START + (VALID - 1) * STEP
    expected = event_id(DEFAULT_MACHINE_ID, source_literal(last))
    latest = _status()["latest_reading"]
    assert latest["event_id"] == expected
    assert latest["timestamp"] == wire_timestamp(last)
    assert math.isclose(latest["sensors"]["TP2"], (VALID - 1) / 10)

    page = json.loads(_get(f"{API}/api/machines/{DEFAULT_MACHINE_ID}/readings?limit=1000"))
    assert len(page["items"]) == VALID
    assert page["items"][0]["event_id"] == expected
    assert page["next_cursor"] is None


def test_the_dashboard_serves_its_page_and_proxies_the_api() -> None:
    assert b'<div id="root">' in _get(f"{DASHBOARD}/")
    assert json.loads(_get(f"{DASHBOARD}/api/health"))["status"] == "ok"


def test_replaying_the_same_rows_changes_nothing(
    db: Database[dict[str, Any]], offsets: Consumer, tmp_path: Path
) -> None:
    parquet = tmp_path / "again.parquet"
    _write_rows(parquet, with_invalid=False)
    before = _message_count(offsets, TOPIC_RAW)
    _replay(parquet)
    assert _message_count(offsets, TOPIC_RAW) == before + VALID
    _wait_until_processed(offsets)
    _assert_stored_once(db)

from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, cast

import bson
import pytest
from confluent_kafka import KafkaError, KafkaException, TopicPartition
from iip_core.processing import dq_entry
from iip_processor import cli
from iip_processor import kafka_io as kio
from iip_processor import loop as lp
from iip_processor import mongo_store as ms
from pymongo import UpdateOne
from pymongo.errors import (
    AutoReconnect,
    BulkWriteError,
    ConnectionFailure,
    ExecutionTimeout,
    NetworkTimeout,
    OperationFailure,
    PyMongoError,
    ServerSelectionTimeoutError,
    WTimeoutError,
)
from redis.exceptions import ConnectionError as RedisConnectionError

PASSWORD = "s3cret-password-value"
ENV = {"MONGO_ROOT_USERNAME": "iip_admin", "MONGO_ROOT_PASSWORD": PASSWORD}
PRODUCER_RECORD = (
    b'{"stage":"producer","issues":[{"field":"timestamp","code":"invalid_timestamp"}],'
    b'"machine_id":"M1","source_row":4,"source_timestamp":"bad","original":{"TP2":1.0}}'
)


# ------------------------------------------------------------------ settings and CLI


def test_settings_defaults() -> None:
    settings = ms.settings_from_env(ENV)
    assert (settings.port, settings.database) == (27017, "iip")
    assert PASSWORD not in repr(settings)


def test_settings_overrides() -> None:
    settings = ms.settings_from_env({**ENV, "MONGO_PORT": "27018", "MONGO_DATABASE": "other"})
    assert (settings.port, settings.database) == (27018, "other")


class DownAdmin:
    def command(self, _name: str) -> Any:
        raise ConnectionFailure("no answer")


class DownMongo:
    admin = DownAdmin()


def test_mongo_host_defaults_to_the_host_machine_and_follows_the_environment() -> None:
    assert ms.settings_from_env(ENV).host == "localhost"
    assert ms.settings_from_env({**ENV, "MONGO_HOST": ""}).host == "localhost"
    settings = ms.settings_from_env({**ENV, "MONGO_HOST": "mongo"})
    assert settings.host == "mongo" and "'mongo'" in repr(settings)
    with ms.make_client(settings) as client:
        assert client._topology_settings.seeds == {("mongo", 27017)}
    with pytest.raises(ms.StartupError, match="cannot reach MongoDB at mongo:27017"):
        ms.check_mongo(cast(Any, DownMongo()), settings)


@pytest.mark.parametrize("missing", ["MONGO_ROOT_USERNAME", "MONGO_ROOT_PASSWORD"])
def test_missing_credentials_are_named(missing: str) -> None:
    env = {k: v for k, v in ENV.items() if k != missing}
    with pytest.raises(ValueError, match=missing):
        ms.settings_from_env(env)


@pytest.mark.parametrize("port", ["abc", "0", "70000", "-1"])
def test_bad_port_is_rejected(port: str) -> None:
    with pytest.raises(ValueError, match="MONGO_PORT"):
        ms.settings_from_env({**ENV, "MONGO_PORT": port})


def test_main_exits_1_on_missing_credentials_without_leaking_the_password(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.ERROR):
        assert cli.main([], {"MONGO_ROOT_PASSWORD": PASSWORD}) == 1
    assert "MONGO_ROOT_USERNAME not set" in caplog.text
    assert PASSWORD not in caplog.text


def test_main_exits_1_on_a_bad_redis_port(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.ERROR):
        assert cli.main([], {**ENV, "REDIS_PORT": "redis"}) == 1
    assert "REDIS_PORT must be a port number" in caplog.text


def test_main_exits_1_with_a_hint_when_redis_is_unreachable(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    closed: list[str] = []

    class Closable:
        def __init__(self, name: str) -> None:
            self.name = name

        def close(self) -> None:
            closed.append(self.name)

    class DownRedis(Closable):
        def ping(self) -> bool:
            raise RedisConnectionError("Connection refused")

    monkeypatch.setattr(cli, "make_producer", lambda _servers: object())
    monkeypatch.setattr(cli, "check_topics", lambda *_args: None)
    monkeypatch.setattr(cli, "make_client", lambda _settings: Closable("mongo"))
    monkeypatch.setattr(cli, "check_mongo", lambda *_args: None)
    monkeypatch.setattr(cli, "make_redis_client", lambda _settings: DownRedis("redis"))
    with caplog.at_level(logging.ERROR):
        assert cli.main([], ENV) == 1
    assert "cannot reach Redis at 127.0.0.1:6379 (ConnectionError)" in caplog.text
    assert "docker compose --profile core up -d" in caplog.text
    assert closed == ["redis", "mongo"]
    assert PASSWORD not in caplog.text


def test_bootstrap_servers_come_from_env_or_flag() -> None:
    assert cli.parse_args([], {}).bootstrap_servers == "localhost:9094"
    assert cli.parse_args([], {"KAFKA_BOOTSTRAP_SERVERS": "h:1"}).bootstrap_servers == "h:1"
    assert cli.parse_args(["--bootstrap-servers", "x:2"], {}).bootstrap_servers == "x:2"


# ------------------------------------------------------------------ MongoDB store


@dataclass
class FakeCollection:
    error: Exception | None = None
    calls: list[tuple[list[UpdateOne], bool]] = field(default_factory=list)

    def bulk_write(self, requests: list[UpdateOne], *, ordered: bool) -> Any:
        self.calls.append((requests, ordered))
        if self.error is not None:
            raise self.error
        return None


NOW = datetime(2026, 12, 18, 9, 0, tzinfo=UTC)


def _store(collection: FakeCollection) -> ms.MongoStore:
    return ms.MongoStore(collection, now=lambda: NOW)


def _write(value: bytes = PRODUCER_RECORD, offset: int = 3) -> lp.DqWrite:
    return lp.DqWrite(dq_entry(value), 0, offset)


def test_upsert_shape_sets_on_insert_only() -> None:
    collection = FakeCollection()
    write, garbage = _write(), _write(b"garbage", 4)
    _store(collection).write([write, garbage])

    [(requests, ordered)] = collection.calls
    assert ordered is False
    assert requests == [
        UpdateOne({"_id": w.entry.id}, {"$setOnInsert": ms.document(w, NOW)}, upsert=True)
        for w in (write, garbage)
    ]
    doc = ms.document(write, NOW)
    assert list(doc) == [
        "stage",
        "reason",
        "issues",
        "event_id",
        "machine_id",
        "timestamp",
        "dlq",
        "record",
        "logged_at",
    ]
    assert doc["stage"] == "producer" and doc["reason"] == "invalid_timestamp"
    assert doc["issues"] == [{"field": "timestamp", "code": "invalid_timestamp"}]
    assert (doc["event_id"], doc["machine_id"], doc["timestamp"]) == (None, "M1", None)
    assert doc["dlq"] == {"partition": 0, "offset": 3}
    assert doc["logged_at"] == NOW
    unknown = ms.document(garbage, NOW)
    assert unknown["stage"] == "unknown" and unknown["record_text"] == "garbage"
    assert "record" not in unknown


@pytest.mark.parametrize(
    "extra",
    [
        b'{"a\\u0000b":1}',
        b"9223372036854775808",
        b"1" * 5_000,
        b'"\\ud800"',
        b'{"\\ud800":1}',
        b"[" * 50 + b"]" * 50,
    ],
    ids=["nul key", "65 bits", "5000 digits", "surrogate", "surrogate key", "too deep"],
)
def test_a_record_bson_cannot_hold_is_stored_as_text(extra: bytes) -> None:
    value = b'{"stage":"producer","issues":[],"x":' + extra + b"}"
    doc = ms.document(_write(value), NOW)
    assert bson.decode(bson.encode(doc))["record_text"] == value.decode()


@pytest.mark.parametrize(
    "error",
    [AutoReconnect("down"), ServerSelectionTimeoutError("no servers")],
)
def test_connection_failures_are_transient(error: Exception) -> None:
    with pytest.raises(lp.TransientError):
        _store(FakeCollection(error)).write([_write()])


def test_duplicate_key_races_are_harmless() -> None:
    error = BulkWriteError({"writeErrors": [{"code": 11000, "index": 0}]})
    _store(FakeCollection(error)).write([_write()])


@pytest.mark.parametrize(
    "error",
    [
        BulkWriteError({"writeErrors": [{"code": 121, "index": 0}]}),
        BulkWriteError({"writeErrors": [{"code": 11000}], "writeConcernErrors": [{"code": 64}]}),
        OperationFailure("Authentication failed.", code=18),
    ],
)
def test_other_errors_are_fatal(error: Exception) -> None:
    with pytest.raises(lp.FatalError):
        _store(FakeCollection(error)).write([_write()])


SECRET = "SECRET-VALUE"
REFUSED: dict[str, Any] = {
    "index": 1,
    "code": 121,
    "errmsg": "Document failed validation",
    "errInfo": {"consideredValue": SECRET},
    "op": {"sensor_data": {"TP2": SECRET}},
}
DUPLICATE: dict[str, Any] = {"index": 0, "code": 11000, "errmsg": "E11000 dup", "op": {"a": SECRET}}
CONCERN: dict[str, Any] = {"code": 64, "errmsg": "waiting for replication timed out"}


@pytest.mark.parametrize(
    ("details", "text"),
    [
        ({"writeErrors": [REFUSED]}, "code 121: Document failed validation"),
        ({"writeErrors": [DUPLICATE, REFUSED]}, "code 121: Document failed validation"),
        (
            {"writeErrors": [DUPLICATE], "writeConcernErrors": [CONCERN]},
            "code 64: waiting for replication timed out",
        ),
        ({"writeErrors": [DUPLICATE]}, "code 11000: E11000 dup"),
        ({"writeErrors": []}, "no error details"),
    ],
    ids=["refused", "duplicate first", "write concern", "only duplicates", "empty"],
)
def test_a_bulk_error_is_described_without_its_documents(
    details: dict[str, Any], text: str
) -> None:
    assert ms.describe(BulkWriteError(details)) == text


def test_a_refused_dlq_record_is_not_in_the_error() -> None:
    with pytest.raises(lp.FatalError) as failure:
        _store(FakeCollection(BulkWriteError({"writeErrors": [REFUSED]}))).write([_write()])
    assert str(failure.value) == (
        "data_quality_logs write failed: code 121: Document failed validation"
    )


# ------------------------------------------------------------------ Kafka adapters


@dataclass
class FakeMetadata:
    topics: dict[str, object]


@dataclass
class FakeMetadataClient:
    topics: tuple[str, ...] = ()
    unreachable: bool = False

    def list_topics(self, *, timeout: float) -> FakeMetadata:
        if self.unreachable:
            raise KafkaException(KafkaError(KafkaError._TRANSPORT))
        return FakeMetadata(dict.fromkeys(self.topics))


def test_check_topics_reports_unreachable_broker() -> None:
    with pytest.raises(kio.StartupError, match=r"cannot reach Kafka at h:1.*docker compose"):
        kio.check_topics(FakeMetadataClient(unreachable=True), "h:1", ["sensor.raw"], 1.0)


def test_check_topics_lists_missing_topics() -> None:
    client = FakeMetadataClient(("sensor.raw",))
    with pytest.raises(kio.StartupError, match=r"sensor\.dlq, sensor\.processed.*kafka-init"):
        kio.check_topics(client, "h:1", ["sensor.raw", "sensor.processed", "sensor.dlq"], 1.0)
    kio.check_topics(client, "h:1", ["sensor.raw"], 1.0)


@dataclass
class FakeMessage:
    offset_: int
    error_: KafkaError | None = None
    topic_: str = "sensor.raw"

    def error(self) -> KafkaError | None:
        return self.error_

    def topic(self) -> str:
        return self.topic_

    def partition(self) -> int:
        return 1

    def offset(self) -> int:
        return self.offset_

    def key(self) -> bytes:
        return b"k"

    def value(self) -> bytes:
        return b"v"


@dataclass
class FakeConsumer:
    messages: list[FakeMessage] = field(default_factory=list)
    commit_error: KafkaException | None = None
    commit_result: list[Any] = field(default_factory=list)
    committed: list[list[TopicPartition]] = field(default_factory=list)

    def consume(self, num_messages: int, timeout: float) -> list[Any]:
        return self.messages[:num_messages]

    def commit(self, *, offsets: list[TopicPartition], asynchronous: Literal[False]) -> list[Any]:
        self.committed.append(offsets)
        if self.commit_error is not None:
            raise self.commit_error
        return self.commit_result


def test_fetch_converts_messages_and_skips_errors(caplog: pytest.LogCaptureFixture) -> None:
    consumer = FakeConsumer([FakeMessage(5), FakeMessage(6, KafkaError(KafkaError._TRANSPORT))])
    with caplog.at_level(logging.WARNING):
        batch = kio.KafkaSource(consumer).fetch(10, 1.0)
    assert batch == [lp.Inbound("sensor.raw", 1, 5, b"k", b"v")]
    assert "consumer error" in caplog.text


def test_every_fetch_touches_the_heartbeat_even_without_messages(tmp_path: Path) -> None:
    beat = tmp_path / "heartbeat"
    source = kio.KafkaSource(FakeConsumer([]), beat)
    assert not beat.exists()
    assert source.fetch(10, 1.0) == []
    assert beat.exists()
    os.utime(beat, (0, 0))
    source.fetch(10, 1.0)
    assert beat.stat().st_mtime > 0


def test_the_heartbeat_file_is_optional() -> None:
    assert kio.heartbeat_from_env({}) is None
    assert kio.heartbeat_from_env({"IIP_HEARTBEAT_FILE": ""}) is None
    assert kio.heartbeat_from_env({"IIP_HEARTBEAT_FILE": "/tmp/beat"}) == Path("/tmp/beat")


def test_fetch_raises_on_fatal_consumer_error() -> None:
    fatal = KafkaError(KafkaError._FATAL, "fenced", fatal=True)
    with pytest.raises(lp.FatalError):
        kio.KafkaSource(FakeConsumer([FakeMessage(1, fatal)])).fetch(10, 1.0)


def test_commit_passes_explicit_offsets() -> None:
    consumer = FakeConsumer()
    assert kio.KafkaSource(consumer).commit({("sensor.raw", 2): 10, ("sensor.dlq", 0): 3})
    [[first, second]] = consumer.committed
    assert (first.topic, first.partition, first.offset) == ("sensor.raw", 2, 10)
    assert (second.topic, second.partition, second.offset) == ("sensor.dlq", 0, 3)


@pytest.mark.parametrize(
    "code", [KafkaError._TRANSPORT, KafkaError.COORDINATOR_NOT_AVAILABLE, KafkaError._TIMED_OUT]
)
def test_commit_while_broker_is_away_is_transient(code: int) -> None:
    consumer = FakeConsumer(commit_error=KafkaException(KafkaError(code)))
    with pytest.raises(lp.TransientError):
        kio.KafkaSource(consumer).commit({("sensor.raw", 0): 1})


@pytest.mark.parametrize(
    "code", [KafkaError.UNKNOWN_MEMBER_ID, KafkaError.ILLEGAL_GENERATION, KafkaError._NO_OFFSET]
)
def test_commit_refused_after_rebalance_reports_lost(code: int) -> None:
    consumer = FakeConsumer(commit_error=KafkaException(KafkaError(code)))
    assert kio.KafkaSource(consumer).commit({("sensor.raw", 0): 1}) is False


@dataclass
class FakePartitionResult:
    error: KafkaError | None
    topic: str = "sensor.raw"
    partition: int = 0


def test_per_partition_commit_error_is_reported() -> None:
    failed = FakePartitionResult(KafkaError(KafkaError.UNKNOWN_MEMBER_ID))
    consumer = FakeConsumer(commit_result=[failed])
    assert kio.KafkaSource(consumer).commit({("sensor.raw", 0): 1}) is False


@dataclass
class FakeStop:
    stopped: bool = False

    def is_set(self) -> bool:
        return self.stopped

    def wait(self, timeout: float) -> bool:
        return self.stopped


@dataclass
class FakeProducer:
    full_for: int = 0
    stop: FakeStop | None = None
    produced: list[tuple[str, bytes | None, bytes]] = field(default_factory=list)
    polls: int = 0
    callbacks: list[Any] = field(default_factory=list)
    refuse: KafkaError | None = None

    def produce(self, topic: str, *, value: bytes, key: bytes | None, on_delivery: Any) -> None:
        if self.refuse is not None:
            raise KafkaException(self.refuse)
        if self.full_for:
            self.full_for -= 1
            raise BufferError("queue full")
        self.produced.append((topic, key, value))
        self.callbacks.append(on_delivery)

    def poll(self, timeout: float) -> int:
        self.polls += 1
        return 0

    def flush(self, timeout: float) -> int:
        for callback in self.callbacks:
            callback(None, None)
        self.callbacks.clear()
        return 0


def test_sink_waits_for_queue_space_and_reports_delivery() -> None:
    producer = FakeProducer(full_for=2)
    reports: list[str | None] = []
    sink = kio.KafkaSink(producer, FakeStop())
    assert sink.send("sensor.dlq", None, b"v", reports.append)
    assert producer.polls == 2 and producer.produced == [("sensor.dlq", None, b"v")]
    assert sink.flush(1.0) == 0 and reports == [None]


def test_sink_gives_up_on_full_queue_when_stopped() -> None:
    sink = kio.KafkaSink(FakeProducer(full_for=10**6), FakeStop(stopped=True))
    assert sink.send("sensor.raw", b"k", b"v", lambda _e: None) is False


def test_sink_stops_cleanly_when_the_producer_refuses_a_message() -> None:
    sink = kio.KafkaSink(FakeProducer(refuse=KafkaError(KafkaError.MSG_SIZE_TOO_LARGE)), FakeStop())
    with pytest.raises(lp.FatalError, match=r"produce to sensor\.dlq refused"):
        sink.send("sensor.dlq", None, b"v" * 10, lambda _e: None)


def test_sink_reports_a_retriable_produce_error_as_transient() -> None:
    transport = KafkaError(KafkaError._TRANSPORT, retriable=True)
    sink = kio.KafkaSink(FakeProducer(refuse=transport), FakeStop())
    with pytest.raises(lp.TransientError):
        sink.send("sensor.dlq", None, b"v", lambda _e: None)


def test_consumer_commits_manually_with_cooperative_assignment() -> None:
    assert kio.CONSUMER_CONFIG["enable.auto.commit"] is False
    assert kio.CONSUMER_CONFIG["partition.assignment.strategy"] == "cooperative-sticky"
    assert kio.CONSUMER_CONFIG["auto.offset.reset"] == "earliest"
    assert kio.PRODUCER_CONFIG["acks"] == "all" and kio.PRODUCER_CONFIG["enable.idempotence"]


@pytest.mark.parametrize(
    "error",
    [
        AutoReconnect("down"),
        NetworkTimeout("socket timed out"),
        ExecutionTimeout("operation exceeded time limit", code=50),
        WTimeoutError("waiting for replication timed out", code=64),
    ],
)
def test_connection_problems_and_timeouts_classify_as_transient(error: PyMongoError) -> None:
    assert isinstance(ms.classify(error, "insert"), lp.TransientError)


def test_other_mongo_errors_classify_as_fatal() -> None:
    result = ms.classify(OperationFailure("Document failed validation", code=121), "insert")
    assert isinstance(result, lp.FatalError)
    assert "insert failed (OperationFailure" in str(result)


@pytest.mark.parametrize(
    "error",
    [
        BulkWriteError({"writeErrors": [REFUSED]}),
        OperationFailure("Document failed validation", code=121, details=REFUSED),
    ],
)
def test_classified_errors_name_the_reason_but_not_the_document(error: PyMongoError) -> None:
    assert str(ms.classify(error, "sensor_readings insert")) == (
        f"sensor_readings insert failed ({type(error).__name__}: "
        "code 121: Document failed validation)"
    )


def test_owner_is_unique_per_run_and_names_the_process() -> None:
    import os
    import re

    first, second = cli.make_owner(), cli.make_owner()
    assert re.fullmatch(rf".+:{os.getpid()}:[0-9a-f]{{8}}", first)
    assert first != second

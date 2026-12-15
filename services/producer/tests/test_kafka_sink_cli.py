import threading
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from confluent_kafka import KafkaError, KafkaException, Message
from iip_producer import cli
from iip_producer import kafka_sink as ks
from iip_producer.replay import Pacer

# `Message` is generic only in the stubs, so the alias uses a string forward reference.
Report = Callable[[KafkaError | None, "Message[bytes, bytes]"], None]


class FakeClient:
    def __init__(self, buffer_errors: int = 0, topics: tuple[str, ...] = ()) -> None:
        self.buffer_errors = buffer_errors
        self.topics = topics
        self.produced: list[tuple[str, bytes, bytes, Report]] = []
        self.polls: list[float] = []
        self.unreachable = False

    def produce(self, topic: str, *, value: bytes, key: bytes, on_delivery: Report) -> None:
        if self.buffer_errors:
            self.buffer_errors -= 1
            raise BufferError("Local: Queue full")
        self.produced.append((topic, value, key, on_delivery))

    def poll(self, timeout: float) -> int:
        self.polls.append(timeout)
        return 0

    def flush(self, timeout: float) -> int:
        return 0

    def list_topics(self, *, timeout: float) -> Any:
        if self.unreachable:
            raise KafkaException(KafkaError(KafkaError._TRANSPORT))
        return SimpleNamespace(topics=dict.fromkeys(self.topics))


# ------------------------------------------------------------------- sink


def test_full_queue_is_retried_in_order_after_polling() -> None:
    client = FakeClient(buffer_errors=2)
    sink = ks.KafkaSink(client, threading.Event())

    assert sink.publish("sensor.raw", b"k", b"v", lambda error: None)

    assert [(t, v, k) for t, v, k, _ in client.produced] == [("sensor.raw", b"v", b"k")]
    assert client.polls == [ks.RETRY_POLL_S, ks.RETRY_POLL_S]


def test_stop_during_full_queue_gives_up_without_producing() -> None:
    client = FakeClient(buffer_errors=10**6)
    stop = threading.Event()
    stop.set()

    assert not ks.KafkaSink(client, stop).publish("sensor.raw", b"k", b"v", lambda error: None)
    assert client.produced == []


def test_delivery_reports_are_translated() -> None:
    client = FakeClient()
    outcomes: list[str | None] = []
    sink = ks.KafkaSink(client, threading.Event())
    sink.publish("sensor.raw", b"k", b"v", outcomes.append)
    report = client.produced[0][3]

    report(None, None)  # type: ignore[arg-type]
    report(KafkaError(KafkaError._MSG_TIMED_OUT), None)  # type: ignore[arg-type]

    assert outcomes[0] is None
    assert outcomes[1] is not None and "timed out" in outcomes[1].lower()


def test_producer_config_guarantees() -> None:
    assert ks.PRODUCER_CONFIG["acks"] == "all"
    assert ks.PRODUCER_CONFIG["enable.idempotence"] is True


# --------------------------------------------------------- startup checks


def test_unreachable_broker_names_the_fix() -> None:
    client = FakeClient()
    client.unreachable = True
    with pytest.raises(ks.StartupError, match=r"cannot reach Kafka at localhost:9094.*compose"):
        ks.check_topics(client, "localhost:9094", ["sensor.raw"], 10)


def test_missing_topics_are_listed() -> None:
    client = FakeClient(topics=("sensor.raw",))
    with pytest.raises(ks.StartupError, match=r"missing: sensor\.dlq.*kafka-init"):
        ks.check_topics(client, "localhost:9094", ["sensor.raw", "sensor.dlq"], 10)


def test_present_topics_pass() -> None:
    client = FakeClient(topics=("sensor.raw", "sensor.dlq", "sensor.processed"))
    ks.check_topics(client, "localhost:9094", ["sensor.raw", "sensor.dlq"], 10)


# -------------------------------------------------------------------- CLI


def test_defaults_are_real_time() -> None:
    args = cli.parse_args([])
    assert cli.pacer_from_args(args) == Pacer(speed=1.0)
    assert args.parquet == Path("data/raw/metropt3.parquet")


@pytest.mark.parametrize(
    ("argv", "pacer"),
    [
        (["--speed", "max"], Pacer(speed=None)),
        (["--speed", "60"], Pacer(speed=60.0)),
        (["--interval", "0.5"], Pacer(speed=None, interval=0.5)),
    ],
)
def test_pacing_flags(argv: list[str], pacer: Pacer) -> None:
    assert cli.pacer_from_args(cli.parse_args(argv)) == pacer


@pytest.mark.parametrize(
    "argv",
    [
        ["--speed", "0"],
        ["--speed", "-1"],
        ["--speed", "fast"],
        ["--interval", "0"],
        ["--speed", "2", "--interval", "1"],
        ["--start", "2020-02-01T00:00:00"],
        ["--end", "2020-2-1 00:00:00"],
        ["--limit", "0"],
    ],
)
def test_invalid_arguments_are_rejected(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as excinfo:
        cli.parse_args(argv)
    assert excinfo.value.code == 2


def test_bootstrap_servers_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:1234")
    assert cli.parse_args([]).bootstrap_servers == "broker:1234"


def test_missing_parquet_exits_1(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    assert cli.main(["--parquet", str(tmp_path / "absent.parquet")]) == 1
    assert "download_dataset.py" in caplog.text


def test_start_after_end_exits_1(caplog: pytest.LogCaptureFixture) -> None:
    argv = ["--start", "2020-03-01 00:00:00", "--end", "2020-02-01 00:00:00"]
    assert cli.main(argv) == 1
    assert "is after --end" in caplog.text

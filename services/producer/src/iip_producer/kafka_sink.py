"""The `Sink` backed by `confluent_kafka.Producer`, plus the startup broker check."""

# Lazy annotations: `Message` is generic only in the type stubs, not at runtime.
from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from typing import Any, Protocol

from confluent_kafka import KafkaError, KafkaException, Message, Producer

from iip_producer.replay import DeliveryCallback, StopSignal

PRODUCER_CONFIG: dict[str, str | int | bool] = {
    "acks": "all",
    "enable.idempotence": True,
    "compression.type": "zstd",
    "linger.ms": 50,
    "message.timeout.ms": 300_000,
    # Compose binds Kafka to 127.0.0.1 only; without this, "localhost" is tried over IPv6 first.
    "broker.address.family": "v4",
}
RETRY_POLL_S = 0.1
STARTUP_TIMEOUT_S = 10.0
START_HINT = "start it with `docker compose --profile core up -d`"


class StartupError(Exception):
    """Kafka is unreachable or not prepared; the message says how to fix it."""


class ProducerClient(Protocol):
    """The subset of `confluent_kafka.Producer` used here, so tests can pass a fake."""

    def produce(
        self,
        topic: str,
        *,
        value: bytes,
        key: bytes,
        on_delivery: Callable[[KafkaError | None, Message[bytes, bytes]], None],
    ) -> None: ...

    def poll(self, timeout: float) -> int: ...

    def flush(self, timeout: float) -> int: ...

    def list_topics(self, *, timeout: float) -> Any: ...  # confluent_kafka types it as Any


def make_producer(bootstrap_servers: str) -> Producer:
    # librdkafka's own connection messages go through `logging` instead of raw stderr.
    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            **PRODUCER_CONFIG,
            "logger": logging.getLogger("iip_producer.librdkafka"),
        }
    )


def check_topics(
    client: ProducerClient, bootstrap_servers: str, topics: Iterable[str], timeout: float
) -> None:
    """Fail fast with an actionable message if the broker or a required topic is missing."""
    try:
        metadata = client.list_topics(timeout=timeout)
    except KafkaException as exc:
        raise StartupError(
            f"cannot reach Kafka at {bootstrap_servers} within {timeout:g} s ({exc}); {START_HINT}"
        ) from exc
    missing = sorted(set(topics) - set(metadata.topics))
    if missing:
        raise StartupError(
            f"Kafka topics missing: {', '.join(missing)}. The kafka-init service creates them; "
            f"{START_HINT} and check `docker compose logs kafka-init`"
        )


class KafkaSink:
    """Queues messages on the producer. A full local queue (e.g. while the broker is down)
    blocks here, polling for delivery reports, so nothing is dropped or reordered."""

    def __init__(self, client: ProducerClient, stop: StopSignal) -> None:
        self._client = client
        self._stop = stop

    def publish(self, topic: str, key: bytes, value: bytes, on_delivery: DeliveryCallback) -> bool:
        def report(error: KafkaError | None, _message: Message[bytes, bytes]) -> None:
            on_delivery(None if error is None else str(error))

        while True:
            try:
                self._client.produce(topic, value=value, key=key, on_delivery=report)
                return True
            except BufferError:
                if self._stop.is_set():
                    return False
                self._client.poll(RETRY_POLL_S)

    def poll(self, timeout: float) -> None:
        self._client.poll(timeout)

    def flush(self, timeout: float) -> int:
        return self._client.flush(timeout)

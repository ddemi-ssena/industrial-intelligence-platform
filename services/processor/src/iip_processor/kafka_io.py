"""Kafka adapters for the batch loop: a manual-commit consumer `Source` and a producer `Sink`."""

# Lazy annotations: `Message` is generic only in the type stubs, not at runtime.
from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any, Final, Literal, Protocol

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer, TopicPartition

from iip_processor.loop import (
    DeliveryCallback,
    FatalError,
    Inbound,
    Offsets,
    StopSignal,
    TransientError,
)

GROUP_ID: Final = "iip-processor"
# Compose binds Kafka to 127.0.0.1 only; without this, "localhost" is tried over IPv6 first.
_ADDRESS_FAMILY: Final = {"broker.address.family": "v4"}
CONSUMER_CONFIG: Final[dict[str, str | int | bool]] = {
    "group.id": GROUP_ID,
    "enable.auto.commit": False,
    "auto.offset.reset": "earliest",
    "partition.assignment.strategy": "cooperative-sticky",
    **_ADDRESS_FAMILY,
}
PRODUCER_CONFIG: Final[dict[str, str | int | bool]] = {
    "acks": "all",
    "enable.idempotence": True,
    "compression.type": "zstd",
    "linger.ms": 50,
    "message.timeout.ms": 300_000,
    **_ADDRESS_FAMILY,
}
RETRY_POLL_S: Final = 0.1
START_HINT: Final = "start it with `docker compose --profile core up -d`"

# Commit failures a retry can fix: the broker or group coordinator is briefly unavailable.
_TRANSIENT_COMMIT_CODES: Final = frozenset(
    {
        KafkaError._TRANSPORT,
        KafkaError._TIMED_OUT,
        KafkaError._ALL_BROKERS_DOWN,
        KafkaError._WAIT_COORD,
        KafkaError.COORDINATOR_NOT_AVAILABLE,
        KafkaError.NOT_COORDINATOR,
        KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
        KafkaError.REQUEST_TIMED_OUT,
        KafkaError.NETWORK_EXCEPTION,
    }
)

log = logging.getLogger(__name__)


class StartupError(Exception):
    """Kafka is unreachable or not prepared; the message says how to fix it."""


def make_consumer(bootstrap_servers: str, group_id: str = GROUP_ID) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            **CONSUMER_CONFIG,
            "group.id": group_id,
            "logger": logging.getLogger("iip_processor.librdkafka"),
        }
    )


def make_producer(bootstrap_servers: str) -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            **PRODUCER_CONFIG,
            "logger": logging.getLogger("iip_processor.librdkafka"),
        }
    )


def heartbeat_from_env(env: Mapping[str, str]) -> Path | None:
    """The `IIP_HEARTBEAT_FILE` path; unset (host runs) means no heartbeat file."""
    text = env.get("IIP_HEARTBEAT_FILE")
    return Path(text) if text else None


class MetadataClient(Protocol):
    def list_topics(self, *, timeout: float) -> Any: ...  # confluent_kafka types it as Any


def check_topics(
    client: MetadataClient, bootstrap_servers: str, topics: Iterable[str], timeout: float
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


class ConsumerClient(Protocol):
    """The subset of `confluent_kafka.Consumer` used here, so tests can pass a fake."""

    def consume(self, num_messages: int, timeout: float) -> list[Message[bytes, bytes]]: ...

    def commit(
        self, *, offsets: list[TopicPartition], asynchronous: Literal[False]
    ) -> list[TopicPartition]: ...


def _transient(error: KafkaError) -> bool:
    return error.retriable() or error.code() in _TRANSIENT_COMMIT_CODES


class KafkaSource:
    """Fetches batches and commits explicit offsets synchronously.

    Each fetch touches `heartbeat` when one is given: the container health check reads its age, so
    a loop that hangs, or keeps retrying MongoDB, Redis or Kafka, turns unhealthy."""

    def __init__(self, consumer: ConsumerClient, heartbeat: Path | None = None) -> None:
        self._consumer = consumer
        self._heartbeat = heartbeat

    def fetch(self, max_messages: int, timeout: float) -> list[Inbound]:
        if self._heartbeat is not None:
            self._heartbeat.touch()
        batch = []
        for message in self._consumer.consume(max_messages, timeout):
            error = message.error()
            if error is not None:
                if error.fatal():
                    raise FatalError(f"fatal consumer error: {error}")
                log.warning("consumer error (librdkafka retries on its own): %s", error)
                continue
            topic, partition, offset = message.topic(), message.partition(), message.offset()
            assert topic is not None and partition is not None and offset is not None
            batch.append(Inbound(topic, partition, offset, message.key(), message.value()))
        return batch

    def commit(self, offsets: Offsets) -> bool:
        partitions = [TopicPartition(t, p, o) for (t, p), o in offsets.items()]
        try:
            result = self._consumer.commit(offsets=partitions, asynchronous=False)
        except KafkaException as exc:
            error = exc.args[0] if exc.args and isinstance(exc.args[0], KafkaError) else None
            if error is not None and _transient(error):
                raise TransientError(str(error)) from exc
            log.warning("commit refused (%s)", error or exc)
            return False
        for partition in result:
            if partition.error is not None:
                if _transient(partition.error):
                    raise TransientError(str(partition.error))
                log.warning(
                    "commit refused for %s[%d] (%s)",
                    partition.topic,
                    partition.partition,
                    partition.error,
                )
                return False
        return True


class ProducerClient(Protocol):
    def produce(
        self,
        topic: str,
        *,
        value: bytes,
        key: bytes | None,
        on_delivery: Callable[[KafkaError | None, Message[bytes, bytes]], None],
    ) -> None: ...

    def poll(self, timeout: float) -> int: ...

    def flush(self, timeout: float) -> int: ...


class KafkaSink:
    """Queues messages on the producer. A full local queue (e.g. while the broker is down)
    blocks here, polling for delivery reports, so nothing is dropped or reordered."""

    def __init__(self, client: ProducerClient, stop: StopSignal) -> None:
        self._client = client
        self._stop = stop

    def send(self, topic: str, key: bytes | None, value: bytes, on_done: DeliveryCallback) -> bool:
        def report(error: KafkaError | None, _message: Message[bytes, bytes]) -> None:
            on_done(None if error is None else str(error))

        while True:
            try:
                self._client.produce(topic, value=value, key=key, on_delivery=report)
                return True
            except BufferError:
                if self._stop.is_set():
                    return False
                self._client.poll(RETRY_POLL_S)
            except KafkaException as exc:
                # Rejected before queueing (e.g. MSG_SIZE_TOO_LARGE): retrying the same message
                # cannot succeed, so stop cleanly instead of crashing with a traceback.
                error = exc.args[0] if exc.args and isinstance(exc.args[0], KafkaError) else None
                if error is not None and error.retriable():
                    raise TransientError(f"produce to {topic} failed: {error}") from exc
                raise FatalError(f"produce to {topic} refused: {error or exc}") from exc

    def flush(self, timeout: float) -> int:
        return self._client.flush(timeout)

"""The processor's batch loop: route `sensor.raw`, mirror `sensor.dlq`, commit only confirmed work.

Kafka and MongoDB are injected through small Protocols, so the loop is tested with fakes.
Delivery is at-least-once: a batch's offsets are committed only after every output message is
acknowledged and every data-quality entry is stored. A crash or a retry can therefore publish an
output twice; outputs are deterministic and deduplicated downstream by `event_id`.
"""

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Final, Protocol

from iip_core.processing import DqEntry, dlq_key, dq_entry, process_raw, processor_dlq_record

TOPIC_RAW: Final = "sensor.raw"
TOPIC_PROCESSED: Final = "sensor.processed"
TOPIC_DLQ: Final = "sensor.dlq"

BATCH_SIZE: Final = 500
POLL_TIMEOUT_S: Final = 1.0
BACKOFF_START_S: Final = 0.5
BACKOFF_MAX_S: Final = 30.0
WAIT_SLICE_S: Final = 0.5  # stop checks during waits; Ctrl+C is not delivered mid-wait on Windows
FLUSH_TIMEOUT_S: Final = 30.0
STATS_INTERVAL_S: Final = 10.0

log = logging.getLogger(__name__)

DeliveryCallback = Callable[[str | None], None]
"""Called once per message with `None` on success or an error description."""

Offsets = dict[tuple[str, int], int]
"""(topic, partition) -> the next offset to consume, i.e. last processed offset + 1."""


class TransientError(Exception):
    """A failure worth retrying with backoff: broker or database briefly unavailable."""


class FatalError(Exception):
    """A failure retrying cannot fix, such as rejected credentials; the processor stops."""


@dataclass(frozen=True)
class Inbound:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None


@dataclass(frozen=True)
class DqWrite:
    """A data-quality entry plus the position of the DLQ message it came from."""

    entry: DqEntry
    partition: int
    offset: int


class Source(Protocol):
    def fetch(self, max_messages: int, timeout: float) -> list[Inbound]: ...

    def commit(self, offsets: Offsets) -> bool:
        """Commit synchronously. `False` means the partitions were lost to a rebalance and the
        batch will be redelivered; raises `TransientError` when a retry can succeed."""
        ...


class Sink(Protocol):
    def send(self, topic: str, key: bytes | None, value: bytes, on_done: DeliveryCallback) -> bool:
        """Queue one message; `False` when a stop was requested while the queue was full."""
        ...

    def flush(self, timeout: float) -> int:
        """Wait for delivery reports; returns how many messages are still outstanding."""
        ...


class Store(Protocol):
    def write(self, writes: Sequence[DqWrite]) -> None:
        """Insert-if-absent; raises `TransientError` (retry) or `FatalError` (stop)."""
        ...


class StopSignal(Protocol):
    def is_set(self) -> bool: ...

    def wait(self, timeout: float) -> bool: ...


@dataclass
class Stats:
    consumed: int = 0
    processed: int = 0
    rejected: int = 0
    dq_logged: int = 0
    retries: int = 0

    def line(self, rate: float) -> str:
        return (
            f"consumed={self.consumed} processed={self.processed} rejected={self.rejected} "
            f"dq_logged={self.dq_logged} retries={self.retries} rate={rate:.0f} msg/s"
        )


@dataclass(frozen=True)
class RunResult:
    stats: Stats
    elapsed_s: float
    unconfirmed: bool = False  # stopped while a batch's outputs were not yet confirmed

    @property
    def exit_code(self) -> int:
        return 2 if self.unconfirmed else 0


@dataclass
class _Output:
    topic: str
    key: bytes | None
    value: bytes


@dataclass
class Processor:
    source: Source
    sink: Sink
    store: Store
    stop: StopSignal
    clock: Callable[[], float]
    stats: Stats = field(default_factory=Stats)

    def run(self) -> RunResult:
        start = last_log = self.clock()
        logged_at_count = 0
        while not self.stop.is_set():
            batch = self.source.fetch(BATCH_SIZE, POLL_TIMEOUT_S)
            if batch and not self._handle(batch):
                return RunResult(self.stats, self.clock() - start, unconfirmed=True)
            now = self.clock()
            if now - last_log >= STATS_INTERVAL_S:
                rate = (self.stats.consumed - logged_at_count) / (now - last_log)
                log.info("progress: %s", self.stats.line(rate))
                last_log, logged_at_count = now, self.stats.consumed
        return RunResult(self.stats, self.clock() - start)

    # ------------------------------------------------------------------ one batch

    def _handle(self, batch: Sequence[Inbound]) -> bool:
        outputs: list[_Output] = []
        writes: list[DqWrite] = []
        offsets: Offsets = {}
        for message in batch:
            self.stats.consumed += 1
            position = (message.topic, message.partition)
            offsets[position] = max(offsets.get(position, 0), message.offset + 1)
            if message.topic == TOPIC_RAW:
                outputs.append(self._route(message))
            elif message.topic == TOPIC_DLQ:
                entry = dq_entry(message.value)
                writes.append(DqWrite(entry, message.partition, message.offset))
            else:
                log.warning("ignoring message from unexpected topic %s", message.topic)

        if not self._deliver(outputs):
            return False
        if writes:
            if not self._retry(lambda: self.store.write(writes), "data_quality_logs write"):
                return False
            self.stats.dq_logged += len(writes)
        committed: list[bool] = []
        if not self._retry(lambda: committed.append(self.source.commit(offsets)), "commit"):
            return False
        if not committed[0]:
            log.warning("offsets lost to a rebalance; the batch will be redelivered")
        return True

    def _route(self, message: Inbound) -> _Output:
        outcome = process_raw(message.key, message.value)
        if outcome.processed is not None:
            self.stats.processed += 1
            assert outcome.machine_id is not None
            return _Output(TOPIC_PROCESSED, outcome.machine_id.encode(), outcome.processed)
        self.stats.rejected += 1
        log.warning(
            "rejected %s[%d]@%d: %s",
            message.topic,
            message.partition,
            message.offset,
            ", ".join(f"{i.field or '<message>'}:{i.code}" for i in outcome.issues),
        )
        record = processor_dlq_record(
            outcome, message.topic, message.partition, message.offset, message.key, message.value
        )
        return _Output(TOPIC_DLQ, dlq_key(outcome, message.key), record)

    # ------------------------------------------------------------------ confirmation

    def _deliver(self, outputs: list[_Output]) -> bool:
        """Publish until every output is acknowledged; `False` if stopped first."""
        pending = outputs
        delay = BACKOFF_START_S
        while pending:
            results: dict[int, str | None] = {}
            for index, output in enumerate(pending):

                def done(
                    error: str | None, index: int = index, results: dict[int, str | None] = results
                ) -> None:
                    results[index] = error

                if not self.sink.send(output.topic, output.key, output.value, done):
                    return False
            self._flush()
            failed_at = [
                i for i in range(len(pending)) if results.get(i, "unconfirmed") is not None
            ]
            if not failed_at:
                return True
            errors = sorted({results.get(i) or "unconfirmed" for i in failed_at})
            self.stats.retries += 1
            log.warning(
                "%d of %d deliveries failed (%s); retrying in %.1f s",
                len(failed_at),
                len(pending),
                "; ".join(errors),
                delay,
            )
            if not self._backoff(delay):
                return False
            delay = min(delay * 2, BACKOFF_MAX_S)
            pending = [pending[i] for i in failed_at]
        return True

    def _flush(self) -> None:
        deadline = self.clock() + FLUSH_TIMEOUT_S
        while self.sink.flush(WAIT_SLICE_S) > 0 and self.clock() < deadline:
            pass

    def _retry(self, operation: Callable[[], object], what: str) -> bool:
        delay = BACKOFF_START_S
        while True:
            try:
                operation()
                return True
            except TransientError as exc:
                self.stats.retries += 1
                log.warning("%s failed (%s); retrying in %.1f s", what, exc, delay)
                if not self._backoff(delay):
                    return False
                delay = min(delay * 2, BACKOFF_MAX_S)

    def _backoff(self, delay: float) -> bool:
        """Wait `delay` seconds in slices; `False` as soon as a stop is requested."""
        due = self.clock() + delay
        while not self.stop.is_set():
            left = due - self.clock()
            if left <= 0:
                return True
            self.stop.wait(min(WAIT_SLICE_S, left))
        return False

"""The processor's batch loop: route `sensor.raw`, persist valid readings, mirror `sensor.dlq`,
commit only confirmed work.

Kafka and MongoDB are injected through small Protocols, so the loop is tested with fakes.
Per batch: valid readings are stored and marked DONE in the ledger first (ADR-0002), then every
output message is published and acknowledged, then data-quality entries are stored, and the
offsets are committed last. A crash or a retry can therefore repeat any step; each step is
idempotent, and outputs are deterministic and deduplicated downstream by `event_id`.
"""

import logging
from collections.abc import Callable, Iterable, Sequence
from dataclasses import asdict, dataclass, field
from typing import Final, Protocol

from iip_core.events import SensorEvent, ValidationIssue
from iip_core.processing import (
    MAX_FIELD_LENGTH,
    DqEntry,
    dlq_key,
    dq_entry,
    process_raw,
    processor_dlq_record,
)

TOPIC_RAW: Final = "sensor.raw"
TOPIC_PROCESSED: Final = "sensor.processed"
TOPIC_DLQ: Final = "sensor.dlq"

BATCH_SIZE: Final = 500
POLL_TIMEOUT_S: Final = 1.0
BACKOFF_START_S: Final = 0.5
BACKOFF_MAX_S: Final = 30.0
WAIT_SLICE_S: Final = 0.5  # stop checks during waits; Ctrl+C is not delivered mid-wait on Windows
DELIVERY_WARNING_S: Final = 30.0  # how often a long wait for delivery reports is logged
STATS_INTERVAL_S: Final = 10.0
MAX_LOGGED_ISSUES: Final = 20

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


@dataclass(frozen=True)
class PersistResult:
    """What one `persist` call did: new copies, takeovers that found a copy, events already DONE,
    and events newly applied to the Redis live state."""

    inserted: int = 0
    skipped_existing: int = 0
    already_done: int = 0
    applied: int = 0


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


class ReadingStore(Protocol):
    def persist(self, events: Sequence[SensorEvent]) -> PersistResult:
        """Store each event in `sensor_readings` and mark it DONE in the ledger (ADR-0002);
        raises `TransientError` (retry the whole batch) or `FatalError` (stop)."""
        ...


class StopSignal(Protocol):
    def is_set(self) -> bool: ...

    def wait(self, timeout: float) -> bool: ...


def count_codes(counts: dict[str, int], issues: Iterable[ValidationIssue]) -> None:
    """Count one message once under each different issue code it has."""
    for code in {issue.code for issue in issues}:
        counts[code] = counts.get(code, 0) + 1


def issue_codes(issues: Sequence[ValidationIssue]) -> list[str]:
    """`field:code` per issue, safe to log: issues never contain raw values, but a field name can
    come from the message, so names are cut and escaped and the list is bounded."""
    codes = [
        f"{_escaped(issue.field) or '<message>'}:{issue.code}"
        for issue in issues[:MAX_LOGGED_ISSUES]
    ]
    if len(issues) > MAX_LOGGED_ISSUES:
        codes.append(f"+{len(issues) - MAX_LOGGED_ISSUES} more")
    return codes


def _escaped(name: str) -> str:
    return name[:MAX_FIELD_LENGTH].encode("unicode_escape").decode("ascii")


@dataclass
class Stats:
    consumed: int = 0
    processed: int = 0
    rejected: int = 0
    stored: int = 0
    skipped_existing: int = 0
    already_done: int = 0
    applied: int = 0
    dq_logged: int = 0
    retries: int = 0
    rejected_codes: dict[str, int] = field(default_factory=dict)  # messages per issue code

    def line(self, rate: float) -> str:
        return (
            f"consumed={self.consumed} processed={self.processed} rejected={self.rejected} "
            f"stored={self.stored} skipped_existing={self.skipped_existing} "
            f"already_done={self.already_done} applied={self.applied} dq_logged={self.dq_logged} "
            f"retries={self.retries} rate={rate:.0f} msg/s"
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
class Output:
    topic: str
    key: bytes | None
    value: bytes


class RetryCounter(Protocol):
    retries: int


@dataclass
class Confirmer:
    """Repeats a batch's deliveries and writes until they are confirmed, with backoff. The processor
    and the scorer both use it, and commit offsets only after it returns `True`."""

    sink: Sink
    stop: StopSignal
    clock: Callable[[], float]
    stats: RetryCounter

    def deliver(self, outputs: Sequence[Output]) -> bool:
        """Publish until every output is acknowledged; `False` if stopped first."""
        pending = list(outputs)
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
            if not self._flush():
                return False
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
                extra={
                    "event": "retry",
                    "operation": "delivery",
                    "delay_s": delay,
                    "failed": len(failed_at),
                    "pending": len(pending),
                },
            )
            if not self._backoff(delay):
                return False
            delay = min(delay * 2, BACKOFF_MAX_S)
            pending = [pending[i] for i in failed_at]
        return True

    def _flush(self) -> bool:
        """Wait until every delivery is reported; `False` if stopped first. The client reports each
        one within its `message.timeout.ms`; resending sooner would only queue a second copy."""
        warn_at = self.clock() + DELIVERY_WARNING_S
        while (waiting := self.sink.flush(WAIT_SLICE_S)) > 0:
            if self.stop.is_set():
                return False
            if self.clock() >= warn_at:
                log.warning("still waiting for %d Kafka delivery reports", waiting)
                warn_at += DELIVERY_WARNING_S
        return True

    def retry(self, operation: Callable[[], object], what: str) -> bool:
        """Run `operation` until it raises no `TransientError`; `False` if stopped first."""
        delay = BACKOFF_START_S
        while True:
            try:
                operation()
                return True
            except TransientError as exc:
                self.stats.retries += 1
                log.warning(
                    "%s failed (%s); retrying in %.1f s",
                    what,
                    exc,
                    delay,
                    extra={"event": "retry", "operation": what, "delay_s": delay},
                )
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


@dataclass
class Processor:
    source: Source
    sink: Sink
    store: Store
    readings: ReadingStore
    stop: StopSignal
    clock: Callable[[], float]
    stats: Stats = field(default_factory=Stats)

    def __post_init__(self) -> None:
        self._confirm = Confirmer(self.sink, self.stop, self.clock, self.stats)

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
                log.info(
                    "progress: %s",
                    self.stats.line(rate),
                    extra={"event": "progress", **asdict(self.stats), "rate": rate},
                )
                last_log, logged_at_count = now, self.stats.consumed
        return RunResult(self.stats, self.clock() - start)

    # ------------------------------------------------------------------ one batch

    def _handle(self, batch: Sequence[Inbound]) -> bool:
        outputs: list[Output] = []
        readings: list[SensorEvent] = []
        writes: list[DqWrite] = []
        offsets: Offsets = {}
        for message in batch:
            self.stats.consumed += 1
            position = (message.topic, message.partition)
            offsets[position] = max(offsets.get(position, 0), message.offset + 1)
            if message.topic == TOPIC_RAW:
                output, event = self._route(message)
                outputs.append(output)
                if event is not None:
                    readings.append(event)
            elif message.topic == TOPIC_DLQ:
                entry = dq_entry(message.value)
                writes.append(DqWrite(entry, message.partition, message.offset))
            else:
                log.warning("ignoring message from unexpected topic %s", message.topic)

        if readings and not self._persist(readings):
            return False
        if not self._confirm.deliver(outputs):
            return False
        if writes:
            if not self._confirm.retry(lambda: self.store.write(writes), "data_quality_logs write"):
                return False
            self.stats.dq_logged += len(writes)
        committed: list[bool] = []
        if not self._confirm.retry(lambda: committed.append(self.source.commit(offsets)), "commit"):
            return False
        if not committed[0]:
            log.warning("offsets lost to a rebalance; the batch will be redelivered")
        return True

    def _persist(self, events: Sequence[SensorEvent]) -> bool:
        """Store the batch's readings (retried as a whole); `False` if stopped first."""
        results: list[PersistResult] = []
        if not self._confirm.retry(
            lambda: results.append(self.readings.persist(events)), "persist"
        ):
            return False
        [result] = results
        self.stats.stored += result.inserted
        self.stats.skipped_existing += result.skipped_existing
        self.stats.already_done += result.already_done
        self.stats.applied += result.applied
        return True

    def _route(self, message: Inbound) -> tuple[Output, SensorEvent | None]:
        outcome = process_raw(message.key, message.value)
        if outcome.processed is not None:
            self.stats.processed += 1
            assert outcome.machine_id is not None
            output = Output(TOPIC_PROCESSED, outcome.machine_id.encode(), outcome.processed)
            return output, outcome.event
        self.stats.rejected += 1
        count_codes(self.stats.rejected_codes, outcome.issues)
        codes = issue_codes(outcome.issues)
        log.warning(
            "rejected %s[%d]@%d: %s",
            message.topic,
            message.partition,
            message.offset,
            ", ".join(codes),
            extra={
                "event": "rejected",
                "topic": message.topic,
                "partition": message.partition,
                "offset": message.offset,
                "codes": codes,
            },
        )
        record = processor_dlq_record(
            outcome, message.topic, message.partition, message.offset, message.key, message.value
        )
        return Output(TOPIC_DLQ, dlq_key(outcome, message.key), record), None

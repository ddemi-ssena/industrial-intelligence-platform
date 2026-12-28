"""Chronological replay of source rows into a sink, with pacing and per-message delivery tracking.

No Kafka here: the loop talks to a `Sink`, and time and stopping are injected, so every path is
unit-testable. `iip_producer.kafka_sink` provides the real sink.
"""

import json
import logging
import math
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

import pandas as pd
from iip_core.events import (
    DEFAULT_MACHINE_ID,
    SENSOR_NAMES,
    ValidationIssue,
    encode_event,
    row_to_event,
)
from iip_dataset import schema

log = logging.getLogger(__name__)

TOPIC_RAW = "sensor.raw"
TOPIC_DLQ = "sensor.dlq"
GAP_LOG_THRESHOLD_S = 3600.0
WAIT_SLICE_S = 0.5
"""Longest single wait, so Ctrl+C is noticed promptly on every platform."""
FLUSH_TIMEOUT_S = 30.0

DeliveryCallback = Callable[[str | None], None]
"""Called once per message: `None` when delivered, otherwise the error text."""


class Sink(Protocol):
    def publish(self, topic: str, key: bytes, value: bytes, on_delivery: DeliveryCallback) -> bool:
        """Queue one message. Returns False if a stop was requested while waiting for space."""
        ...

    def poll(self, timeout: float) -> None: ...

    def flush(self, timeout: float) -> int: ...


class StopSignal(Protocol):
    def is_set(self) -> bool: ...

    def wait(self, timeout: float | None = None) -> bool: ...


@dataclass(frozen=True)
class SourceRow:
    index: int
    timestamp: str
    """The literal source timestamp, `YYYY-MM-DD HH:MM:SS`."""
    time: datetime
    values: Mapping[str, float]


@dataclass(frozen=True)
class Pacer:
    """When each message is due, relative to the first one.

    `speed` divides source time (1.0 = real time); `None` with no `interval` means no waiting.
    `interval` is a fixed wait between messages and ignores source time.
    """

    speed: float | None = 1.0
    interval: float | None = None

    @property
    def follows_source(self) -> bool:
        return self.interval is None and self.speed is not None

    def offset(self, position: int, source_offset_s: float) -> float:
        if self.interval is not None:
            return position * self.interval
        if self.speed is None:
            return 0.0
        return source_offset_s / self.speed

    def describe(self) -> str:
        if self.interval is not None:
            return f"fixed interval {self.interval:g} s"
        return "max speed" if self.speed is None else f"speed {self.speed:g}x"


@dataclass(frozen=True)
class ReplayResult:
    rows_read: int
    published: int
    dlq: int
    delivered: int
    failed: int
    unconfirmed: int
    stopped: bool
    resume_from: str | None
    """Source timestamp to pass to `--start` to continue without skipping a row."""
    elapsed_s: float

    @property
    def exit_code(self) -> int:
        return 2 if self.failed or self.unconfirmed else 0


class DeliveryTracker:
    """Tracks every queued message until its delivery callback reports success or failure."""

    def __init__(self) -> None:
        self._pending: dict[int, str] = {}
        self._failed: dict[int, str] = {}
        self.delivered = 0

    def track(self, position: int, source_timestamp: str, topic: str) -> DeliveryCallback:
        self._pending[position] = source_timestamp

        def on_delivery(error: str | None) -> None:
            self._pending.pop(position, None)
            if error is None:
                self.delivered += 1
            else:
                self._failed[position] = source_timestamp
                log.error("delivery to %s failed for %s: %s", topic, source_timestamp, error)

        return on_delivery

    def forget(self, position: int) -> None:
        """Drop a message that was never queued."""
        self._pending.pop(position, None)

    @property
    def failed(self) -> int:
        return len(self._failed)

    @property
    def unconfirmed(self) -> int:
        return len(self._pending)

    def earliest_unconfirmed(self) -> str | None:
        positions = self._pending.keys() | self._failed.keys()
        if not positions:
            return None
        first = min(positions)
        return self._failed.get(first) or self._pending[first]


def select_rows(
    df: pd.DataFrame, start: str | None = None, end: str | None = None, limit: int | None = None
) -> pd.DataFrame:
    """Rows to replay, in chronological order; `start`/`end` are inclusive source literals."""
    ts = df[schema.TIMESTAMP_PARSED_COLUMN]
    if not ts.is_monotonic_increasing:
        log.warning("source rows are not in time order; sorting by timestamp, then index")
        df = df.sort_values([schema.TIMESTAMP_PARSED_COLUMN, schema.INDEX_COLUMN], kind="stable")
        ts = df[schema.TIMESTAMP_PARSED_COLUMN]
    if start is not None:
        df = df[ts >= pd.Timestamp(start)]
    if end is not None:
        df = df[df[schema.TIMESTAMP_PARSED_COLUMN] <= pd.Timestamp(end)]
    return df.head(limit) if limit is not None else df


def iter_rows(df: pd.DataFrame) -> Iterator[SourceRow]:
    columns = [
        schema.INDEX_COLUMN,
        schema.TIMESTAMP_COLUMN,
        schema.TIMESTAMP_PARSED_COLUMN,
        *schema.SENSOR_COLUMNS,
    ]
    for index, literal, parsed, *values in df[columns].itertuples(index=False, name=None):
        yield SourceRow(
            index=int(index),
            timestamp=str(literal),
            time=pd.Timestamp(parsed).to_pydatetime(),
            values=dict(zip(schema.SENSOR_COLUMNS, (float(v) for v in values), strict=True)),
        )


def dlq_envelope(row: SourceRow, issues: Sequence[ValidationIssue], machine_id: str) -> bytes:
    """Producer-stage DLQ record: deterministic, no wall-clock fields (docs/event-schema.md)."""
    original = {
        name: value if math.isfinite(value) else None
        for name in SENSOR_NAMES
        if (value := row.values.get(name)) is not None
    }
    record = {
        "stage": "producer",
        "issues": [{"field": i.field, "code": i.code} for i in issues],
        "machine_id": machine_id,
        "source_row": row.index,
        "source_timestamp": row.timestamp,
        "original": original,
    }
    return json.dumps(record, separators=(",", ":"), allow_nan=False).encode()


def _wait_until(stop: StopSignal, clock: Callable[[], float], due: float) -> bool:
    """Wait until `due` in short slices; True as soon as a stop is requested."""
    while (remaining := due - clock()) > 0:
        if stop.wait(min(remaining, WAIT_SLICE_S)):
            return True
    return False


def replay(
    rows: Iterable[SourceRow],
    sink: Sink,
    pacer: Pacer,
    *,
    clock: Callable[[], float],
    stop: StopSignal,
    machine_id: str = DEFAULT_MACHINE_ID,
    flush_timeout: float = FLUSH_TIMEOUT_S,
) -> ReplayResult:
    """Publish rows in order: events to `sensor.raw`, unconvertible rows to `sensor.dlq`.

    Message i is due at `t0 + pacer.offset(i, source offset)`. A message already overdue is sent
    at once, so there is no negative wait and no catch-up sleeping. Reading stops on a stop
    request or the first failed delivery; everything queued is then flushed and accounted for.
    """
    tracker = DeliveryTracker()
    started = clock()
    t0: float | None = None
    first: SourceRow | None = None
    previous: SourceRow | None = None
    rows_read = published = dlq = 0
    next_unread: str | None = None
    stopped = False

    for position, row in enumerate(rows):
        if stop.is_set():
            stopped, next_unread = True, row.timestamp
            break
        if tracker.failed:
            next_unread = row.timestamp
            break
        if t0 is None or first is None:
            t0, first = clock(), row
        due = t0 + pacer.offset(position, (row.time - first.time).total_seconds())
        delay = due - clock()
        if previous is not None and pacer.follows_source:
            gap_s = (row.time - previous.time).total_seconds()
            if gap_s > GAP_LOG_THRESHOLD_S:
                log.info(
                    "dataset gap of %.2f h (%s -> %s): waiting %.0f s at %s",
                    gap_s / 3600,
                    previous.timestamp,
                    row.timestamp,
                    max(delay, 0.0),
                    pacer.describe(),
                )
        if delay > 0 and _wait_until(stop, clock, due):
            stopped, next_unread = True, row.timestamp
            break

        result = row_to_event(row.timestamp, row.values, machine_id)
        if result.event is not None:
            topic, value = TOPIC_RAW, encode_event(result.event)
        else:
            topic, value = TOPIC_DLQ, dlq_envelope(row, result.issues, machine_id)
            codes = [f"{i.field}:{i.code}" for i in result.issues]
            log.warning(
                "row %s (%s) rejected to %s: %s",
                row.index,
                row.timestamp,
                topic,
                ", ".join(codes),
                extra={
                    "event": "rejected",
                    "row": row.index,
                    "source_timestamp": row.timestamp,
                    "topic": topic,
                    "codes": codes,
                },
            )
        callback = tracker.track(position, row.timestamp, topic)
        if not sink.publish(topic, machine_id.encode(), value, callback):
            tracker.forget(position)
            stopped, next_unread = True, row.timestamp
            break
        rows_read += 1
        if topic == TOPIC_RAW:
            published += 1
        else:
            dlq += 1
        previous = row
        sink.poll(0)

    sink.flush(flush_timeout)
    return ReplayResult(
        rows_read=rows_read,
        published=published,
        dlq=dlq,
        delivered=tracker.delivered,
        failed=tracker.failed,
        unconfirmed=tracker.unconfirmed,
        stopped=stopped,
        resume_from=tracker.earliest_unconfirmed() or next_unread,
        elapsed_s=clock() - started,
    )

"""The scorer's batch loop: features and scores for `sensor.processed`, anomalies written to
MongoDB, `sensor.anomalies` and the Redis counters, offsets committed last (docs/scorer.md).

Kafka, MongoDB, Redis and the model are injected through small Protocols, so the loop is tested
with fakes. Per batch, the features and scores are computed once; only the writes are retried.
Writes go MongoDB first (the source of truth), then Kafka with confirmed delivery, then Redis,
then the offset commit. Every write is idempotent on `anomaly:<event_id>`, so a crash or a retry
can repeat any of them harmlessly.
"""

import logging
import math
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from typing import Final, Protocol

from iip_core.anomalies import anomaly_document, anomaly_message
from iip_core.events import SensorEvent
from iip_core.features import ChronologyError, FeatureBuilder, Features
from iip_core.processing import decode_processed
from iip_processor.loop import (
    POLL_TIMEOUT_S,
    STATS_INTERVAL_S,
    Confirmer,
    FatalError,
    Inbound,
    Offsets,
    Output,
    Sink,
    Source,
    StopSignal,
    count_codes,
    issue_codes,
)

TOPIC_PROCESSED: Final = "sensor.processed"
TOPIC_ANOMALIES: Final = "sensor.anomalies"
BATCH_SIZE: Final = 500

SCORED: Final = "scored"
TRANSITION: Final = "transition"
MISSING: Final = "missing"

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Verdict:
    """The model's output for one reading (docs/mlflow.md, model contract)."""

    status: str  # scored, transition or missing
    score: float  # NaN unless scored
    is_anomaly: bool


@dataclass(frozen=True)
class Anomaly:
    event: SensorEvent
    score: float


class Model(Protocol):
    name: str
    version: str

    def score(self, rows: Sequence[Features]) -> list[Verdict]:
        """One verdict per row, in order; raises `FatalError` when the model fails."""
        ...


class AnomalyStore(Protocol):
    def insert(self, documents: Sequence[dict[str, object]]) -> int:
        """Insert-if-absent by `_id`; return how many are new. Raises `TransientError` (retry)
        or `FatalError` (stop)."""
        ...


class LiveCounters(Protocol):
    def apply(self, anomalies: Sequence[tuple[SensorEvent, bytes]]) -> int:
        """Count each anomaly (its event and `sensor.anomalies` JSON) once and publish it on
        `live:events` when newly counted; return how many were newly counted. Raises
        `TransientError` (retry) or `FatalError` (stop)."""
        ...


@dataclass
class Stats:
    consumed: int = 0
    scored: int = 0
    transition: int = 0
    missing: int = 0
    invalid: int = 0
    stale: int = 0
    anomalies: int = 0
    stored: int = 0
    counted: int = 0
    retries: int = 0
    invalid_codes: dict[str, int] = field(default_factory=dict)  # messages per issue code

    def line(self, rate: float) -> str:
        return (
            f"consumed={self.consumed} scored={self.scored} transition={self.transition} "
            f"missing={self.missing} invalid={self.invalid} stale={self.stale} "
            f"anomalies={self.anomalies} stored={self.stored} counted={self.counted} "
            f"retries={self.retries} rate={rate:.0f} msg/s"
        )


@dataclass(frozen=True)
class RunResult:
    stats: Stats
    elapsed_s: float
    unconfirmed: bool = False  # stopped while a batch's writes were not yet confirmed

    @property
    def exit_code(self) -> int:
        return 2 if self.unconfirmed else 0


@dataclass
class Scorer:
    source: Source
    sink: Sink
    store: AnomalyStore
    counters: LiveCounters
    model: Model
    stop: StopSignal
    clock: Callable[[], float]
    features: FeatureBuilder = field(default_factory=FeatureBuilder)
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
        offsets: Offsets = {}
        events: list[SensorEvent] = []
        rows: list[Features] = []
        for message in batch:
            self.stats.consumed += 1
            position = (message.topic, message.partition)
            offsets[position] = max(offsets.get(position, 0), message.offset + 1)
            if message.topic != TOPIC_PROCESSED:
                log.warning("ignoring message from unexpected topic %s", message.topic)
                continue
            result = decode_processed(message.value)
            if result.event is None:
                self.stats.invalid += 1
                count_codes(self.stats.invalid_codes, result.issues)
                codes = issue_codes(result.issues)
                log.warning(
                    "skipping invalid %s[%d]@%d: %s",
                    message.topic,
                    message.partition,
                    message.offset,
                    ", ".join(codes),
                    extra={
                        "event": "invalid",
                        "topic": message.topic,
                        "partition": message.partition,
                        "offset": message.offset,
                        "codes": codes,
                    },
                )
                continue
            try:
                rows.append(self.features.features_for(result.event))
            except ChronologyError:
                self.stats.stale += 1  # a redelivery, or older than the machine's last reading
                continue
            events.append(result.event)

        anomalies = self._score(events, rows)
        if anomalies and not self._write(anomalies):
            return False
        committed: list[bool] = []
        if not self._confirm.retry(lambda: committed.append(self.source.commit(offsets)), "commit"):
            return False
        if not committed[0]:
            log.warning("offsets lost to a rebalance; the batch will be redelivered")
        return True

    def _score(self, events: Sequence[SensorEvent], rows: Sequence[Features]) -> list[Anomaly]:
        if not rows:
            return []
        verdicts = self.model.score(rows)
        if len(verdicts) != len(rows):
            raise FatalError(f"the model returned {len(verdicts)} verdicts for {len(rows)} rows")
        anomalies = []
        for event, verdict in zip(events, verdicts, strict=True):
            if verdict.status == SCORED:
                self.stats.scored += 1
                if verdict.is_anomaly:
                    if not math.isfinite(verdict.score):
                        raise FatalError(
                            f"the model flagged {event.event_id} with a non-finite score "
                            f"{verdict.score!r}"
                        )
                    anomalies.append(Anomaly(event, verdict.score))
            elif verdict.status == TRANSITION:
                self.stats.transition += 1
            elif verdict.status == MISSING:
                self.stats.missing += 1
            else:
                raise FatalError(f"the model returned an unknown status {verdict.status!r}")
        self.stats.anomalies += len(anomalies)
        return anomalies

    def _write(self, anomalies: Sequence[Anomaly]) -> bool:
        """MongoDB, then Kafka, then Redis, each retried until it succeeds; `False` if stopped."""
        name, version = self.model.name, self.model.version
        documents = [anomaly_document(a.event, a.score, name, version) for a in anomalies]
        inserted: list[int] = []
        if not self._confirm.retry(lambda: inserted.append(self.store.insert(documents)), "store"):
            return False
        self.stats.stored += inserted[0]
        messages = [
            Output(
                TOPIC_ANOMALIES,
                a.event.machine_id.encode(),
                anomaly_message(a.event, a.score, name, version),
            )
            for a in anomalies
        ]
        if not self._confirm.deliver(messages):
            return False
        live = [(a.event, m.value) for a, m in zip(anomalies, messages, strict=True)]
        counted: list[int] = []
        if not self._confirm.retry(lambda: counted.append(self.counters.apply(live)), "counters"):
            return False
        self.stats.counted += counted[0]
        return True

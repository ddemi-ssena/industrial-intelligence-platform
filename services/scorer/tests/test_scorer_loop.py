"""The scorer loop against fakes: what is written, in which order, and what is retried."""

import json
import logging
import math
from collections.abc import Sequence
from dataclasses import dataclass, field

import pytest
from iip_core import events as ev
from iip_core.features import Features
from iip_core.processing import encode_processed
from iip_processor.loop import DeliveryCallback, FatalError, Inbound, Offsets, TransientError
from iip_scorer import loop as sl

MACHINE = ev.DEFAULT_MACHINE_ID


def _event(second: int, machine: str = MACHINE) -> ev.SensorEvent:
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 1.5 + second)
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1))
    return ev.build_event(f"2020-02-01 00:{second // 60:02d}:{second % 60:02d}", values, machine)


def _msg(offset: int, second: int, partition: int = 0, machine: str = MACHINE) -> Inbound:
    value = encode_processed(_event(second, machine))
    return Inbound(sl.TOPIC_PROCESSED, partition, offset, machine.encode(), value)


@dataclass
class Harness:
    """Fake clock, stop, source, sink, store, counters and model sharing one event log."""

    batches: list[list[Inbound]]
    verdicts: dict[str, sl.Verdict] = field(default_factory=dict)  # by TP2 value; default scored
    now: float = 0.0
    stopped: bool = False
    log: list[str] = field(default_factory=list)
    sent: list[tuple[str, bytes | None, bytes]] = field(default_factory=list)
    commits: list[Offsets] = field(default_factory=list)
    stored: dict[object, dict[str, object]] = field(default_factory=dict)
    counted: set[str] = field(default_factory=set)
    applied: list[tuple[ev.SensorEvent, bytes]] = field(default_factory=list)
    scored_rows: list[int] = field(default_factory=list)
    store_errors: list[Exception] = field(default_factory=list)
    counter_errors: list[Exception] = field(default_factory=list)
    delivery_errors: list[str | None] = field(default_factory=list)
    name: str = "iip_anomaly_detector"
    version: str = "3"

    # Source
    def fetch(self, max_messages: int, timeout: float) -> list[Inbound]:
        if not self.batches:
            self.stopped = True
            return []
        return self.batches.pop(0)

    def commit(self, offsets: Offsets) -> bool:
        self.log.append("commit")
        self.commits.append(dict(offsets))
        return True

    # Sink
    def send(self, topic: str, key: bytes | None, value: bytes, on_done: DeliveryCallback) -> bool:
        self.log.append("send")
        self.sent.append((topic, key, value))
        on_done(self.delivery_errors.pop(0) if self.delivery_errors else None)
        return True

    def flush(self, timeout: float) -> int:
        return 0

    # Store
    def insert(self, documents: Sequence[dict[str, object]]) -> int:
        self.log.append("store")
        if self.store_errors:
            raise self.store_errors.pop(0)
        new = [d for d in documents if d["_id"] not in self.stored]
        self.stored.update({d["_id"]: d for d in new})
        return len(new)

    # Counters
    def apply(self, anomalies: Sequence[tuple[ev.SensorEvent, bytes]]) -> int:
        self.log.append("counters")
        if self.counter_errors:
            raise self.counter_errors.pop(0)
        self.applied.extend(anomalies)
        new = {event.event_id for event, _ in anomalies} - self.counted
        self.counted |= new
        return len(new)

    # Model
    def score(self, rows: Sequence[Features]) -> list[sl.Verdict]:
        self.log.append("score")
        self.scored_rows.append(len(rows))
        default = sl.Verdict(sl.SCORED, 0.1, False)
        return [self.verdicts.get(str(r["tp2_lag_1"] or "first"), default) for r in rows]

    # StopSignal and clock
    def is_set(self) -> bool:
        return self.stopped

    def wait(self, timeout: float) -> bool:
        self.now += timeout
        return self.stopped

    def clock(self) -> float:
        return self.now

    def scorer(self) -> sl.Scorer:
        return sl.Scorer(self, self, self, self, self, self, self.clock)


def _flag(lag: float) -> tuple[str, sl.Verdict]:
    """The verdict of the reading whose previous TP2 was `lag` (the reading after it)."""
    return str(lag), sl.Verdict(sl.SCORED, 0.9, True)


def test_an_anomaly_is_stored_published_and_counted_before_the_commit() -> None:
    h = Harness([[_msg(0, 0), _msg(1, 1), _msg(2, 2)]], dict([_flag(2.5)]))  # second 2 flagged
    result = h.scorer().run()
    assert h.log == ["score", "store", "send", "counters", "commit"]
    flagged = _event(2)
    assert list(h.stored) == [f"anomaly:{flagged.event_id}"]
    doc = h.stored[f"anomaly:{flagged.event_id}"]
    assert (doc["score"], doc["model_name"], doc["model_version"]) == (
        0.9,
        "iip_anomaly_detector",
        "3",
    )
    [(topic, key, value)] = h.sent
    assert (topic, key) == (sl.TOPIC_ANOMALIES, MACHINE.encode())
    assert json.loads(value)["anomaly_id"] == f"anomaly:{flagged.event_id}"
    assert h.counted == {flagged.event_id}
    assert h.applied == [(flagged, value)]  # the counters get the published JSON too
    assert h.commits == [{(sl.TOPIC_PROCESSED, 0): 3}]
    assert h.scored_rows == [3]
    assert (result.stats.scored, result.stats.anomalies, result.stats.stored) == (3, 1, 1)
    assert result.exit_code == 0


def test_transition_and_missing_readings_are_never_written() -> None:
    nan = math.nan
    verdicts = {
        "first": sl.Verdict(sl.TRANSITION, nan, False),
        "1.5": sl.Verdict(sl.MISSING, nan, True),  # is_anomaly is ignored unless scored
    }
    h = Harness([[_msg(0, 0), _msg(1, 1)]], verdicts)
    stats = h.scorer().run().stats
    assert h.log == ["score", "commit"]
    assert (stats.transition, stats.missing, stats.scored, stats.anomalies) == (1, 1, 0, 0)


def test_a_batch_without_anomalies_only_commits() -> None:
    h = Harness([[_msg(0, 0)]])
    h.scorer().run()
    assert h.log == ["score", "commit"]


@pytest.mark.parametrize("failing", ["store", "counters"])
def test_a_transient_write_failure_retries_without_rescoring(failing: str) -> None:
    h = Harness([[_msg(0, 0), _msg(1, 1)]], dict([_flag(1.5)]))
    errors = h.store_errors if failing == "store" else h.counter_errors
    errors.append(TransientError("down"))
    stats = h.scorer().run().stats
    assert h.log.count("score") == 1
    assert h.log.count(failing) == 2
    assert h.log[-1] == "commit"
    assert stats.retries == 1
    assert (len(h.stored), len(h.counted)) == (1, 1)


def test_a_failed_delivery_is_retried() -> None:
    h = Harness([[_msg(0, 0), _msg(1, 1)]], dict([_flag(1.5)]))
    h.delivery_errors.append("broker down")
    stats = h.scorer().run().stats
    assert h.log == ["score", "store", "send", "send", "counters", "commit"]
    assert stats.retries == 1


def test_a_fatal_failure_stops_without_committing() -> None:
    h = Harness([[_msg(0, 0), _msg(1, 1)]], dict([_flag(1.5)]))
    h.counter_errors.append(FatalError("bug"))
    with pytest.raises(FatalError):
        h.scorer().run()
    assert h.commits == []


def test_a_stop_during_a_retry_leaves_the_batch_uncommitted() -> None:
    h = Harness([[_msg(0, 0), _msg(1, 1)]], dict([_flag(1.5)]))
    h.store_errors.extend([TransientError("down")] * 100)
    original = h.wait

    def wait(timeout: float) -> bool:
        h.stopped = True
        return original(timeout)

    h.wait = wait  # type: ignore[method-assign]
    result = h.scorer().run()
    assert result.unconfirmed and result.exit_code == 2
    assert h.commits == []


def test_a_stop_while_waiting_for_delivery_reports_leaves_the_batch_uncommitted() -> None:
    h = Harness([[_msg(0, 0), _msg(1, 1)]], dict([_flag(1.5)]))

    def flush(timeout: float) -> int:
        h.now += timeout
        h.stopped = h.now >= 5.0
        return 1

    h.flush = flush  # type: ignore[method-assign]
    result = h.scorer().run()
    assert result.exit_code == 2 and h.now == 5.0
    assert h.commits == [] and h.log.count("send") == 1


def test_invalid_and_stale_messages_are_skipped_and_committed() -> None:
    bad = Inbound(sl.TOPIC_PROCESSED, 0, 1, MACHINE.encode(), b"not json")
    h = Harness([[_msg(0, 5), bad, _msg(2, 5), _msg(3, 4), _msg(4, 6)]])
    stats = h.scorer().run().stats
    assert (stats.invalid, stats.stale, stats.scored) == (1, 2, 2)
    assert h.scored_rows == [2]
    assert h.commits == [{(sl.TOPIC_PROCESSED, 0): 5}]


def test_invalid_messages_and_progress_carry_fields(caplog: pytest.LogCaptureFixture) -> None:
    bad = Inbound(sl.TOPIC_PROCESSED, 0, 1, MACHINE.encode(), b"SECRET-VALUE")
    h = Harness([[_msg(0, 5), bad]])
    original = h.fetch

    def slow_fetch(max_messages: int, timeout: float) -> list[Inbound]:
        h.now += 10.0
        return original(max_messages, timeout)

    h.fetch = slow_fetch  # type: ignore[method-assign]
    with caplog.at_level(logging.INFO):
        stats = h.scorer().run().stats
    fields = [vars(r) for r in caplog.records if "event" in vars(r)]
    [invalid] = [f for f in fields if f["event"] == "invalid"]
    assert (invalid["topic"], invalid["partition"], invalid["offset"]) == ("sensor.processed", 0, 1)
    progress = next(f for f in fields if f["event"] == "progress")
    assert (progress["consumed"], progress["scored"], progress["rate"]) == (2, 1, 0.2)
    assert progress["invalid_codes"] == stats.invalid_codes and len(stats.invalid_codes) == 1
    assert "SECRET-VALUE" not in str(fields)


def test_a_hostile_field_name_stays_on_one_log_line(caplog: pytest.LogCaptureFixture) -> None:
    payload = json.loads(encode_processed(_event(0))) | {"a\nWARNING forged": 1}
    bad = Inbound(sl.TOPIC_PROCESSED, 0, 1, MACHINE.encode(), json.dumps(payload).encode())
    with caplog.at_level(logging.INFO):
        Harness([[bad]]).scorer().run()
    [record] = [r for r in caplog.records if vars(r).get("event") == "invalid"]
    assert vars(record)["codes"] == [r"a\nWARNING forged:unexpected_field"]
    assert len(record.getMessage().splitlines()) == 1


def test_a_redelivered_batch_is_stale_and_writes_nothing_again() -> None:
    batch = [_msg(0, 0), _msg(1, 1)]
    h = Harness([batch, list(batch)], dict([_flag(1.5)]))
    stats = h.scorer().run().stats
    assert stats.stale == 2
    assert len(h.stored) == 1 and len(h.sent) == 1


def test_offsets_cover_every_partition_fetched() -> None:
    other = "SIM_MACHINE_02"
    h = Harness([[_msg(7, 0, 0), _msg(3, 0, 2, other), _msg(8, 1, 0), _msg(4, 1, 2, other)]])
    h.scorer().run()
    assert h.commits == [{(sl.TOPIC_PROCESSED, 0): 9, (sl.TOPIC_PROCESSED, 2): 5}]


def test_machines_have_separate_feature_histories() -> None:
    other = "SIM_MACHINE_02"
    h = Harness([[_msg(0, 5), _msg(1, 3, 1, other)]])
    stats = h.scorer().run().stats
    assert stats.stale == 0 and stats.scored == 2


@pytest.mark.parametrize(
    ("verdicts", "message"),
    [([], "0 verdicts for 1 rows"), ([sl.Verdict("odd", 0.0, False)], "unknown status")],
)
def test_a_model_contract_breach_is_fatal(verdicts: list[sl.Verdict], message: str) -> None:
    h = Harness([[_msg(0, 0)]])
    h.score = lambda rows: verdicts  # type: ignore[method-assign]
    with pytest.raises(FatalError, match=message):
        h.scorer().run()
    assert h.commits == []


@pytest.mark.parametrize("score", [math.nan, math.inf, -math.inf])
def test_a_flagged_non_finite_score_is_fatal_before_any_write(score: float) -> None:
    h = Harness([[_msg(0, 0), _msg(1, 1)]], {"1.5": sl.Verdict(sl.SCORED, score, True)})
    with pytest.raises(FatalError, match="non-finite score"):
        h.scorer().run()
    assert h.log == ["score"]
    assert h.stored == {} and h.sent == [] and h.commits == []


def test_an_unflagged_non_finite_score_is_not_written_and_commits() -> None:
    h = Harness([[_msg(0, 0), _msg(1, 1)]], {"1.5": sl.Verdict(sl.SCORED, math.nan, False)})
    result = h.scorer().run()
    assert h.log == ["score", "commit"]
    assert (result.stats.scored, result.stats.anomalies, result.exit_code) == (2, 0, 0)

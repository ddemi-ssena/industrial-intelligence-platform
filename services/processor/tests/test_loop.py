import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import pytest
from confluent_kafka import KafkaError, KafkaException
from iip_core import events as ev
from iip_core.processing import dq_entry, process_raw
from iip_processor import loop as lp
from iip_processor.kafka_io import KafkaSink

MACHINE = ev.DEFAULT_MACHINE_ID
KEY = MACHINE.encode()


def _values(**overrides: object) -> dict[str, object]:
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 1.5)
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1.0))
    values.update(overrides)
    return values


def _valid(second: int = 0) -> bytes:
    return ev.encode_event(ev.build_event(f"2020-02-01 00:00:{second:02d}", _values()))


def _raw(
    offset: int, value: bytes | None, key: bytes | None = KEY, partition: int = 0
) -> lp.Inbound:
    return lp.Inbound(lp.TOPIC_RAW, partition, offset, key, value)


def _dlq(offset: int, value: bytes) -> lp.Inbound:
    return lp.Inbound(lp.TOPIC_DLQ, 0, offset, None, value)


PRODUCER_RECORD = json.dumps(
    {
        "stage": "producer",
        "issues": [{"field": "sensor_data.LPS", "code": "invalid_digital_value"}],
        "machine_id": MACHINE,
        "source_row": 3,
        "source_timestamp": "2020-02-01 00:00:30",
        "original": _values(LPS=0.5),
    }
).encode()


@dataclass
class Harness:
    """Fake clock, stop signal, source, sink and store sharing one event log."""

    batches: list[list[lp.Inbound]]
    now: float = 0.0
    stopped: bool = False
    stop_at: float | None = None
    events: list[str] = field(default_factory=list)
    sent: list[tuple[str, bytes | None, bytes]] = field(default_factory=list)
    commits: list[lp.Offsets] = field(default_factory=list)
    writes: list[list[lp.DqWrite]] = field(default_factory=list)
    delivery_errors: list[dict[int, str | None]] = field(default_factory=list)  # per attempt
    store_failures: int = 0
    store_fatal: bool = False
    persisted: list[list[str]] = field(default_factory=list)
    persist_failures: int = 0
    persist_fatal: bool = False
    commit_failures: int = 0
    commit_result: bool = True
    refuse_send: bool = False
    _attempt: int = 0
    _queued: list[tuple[int, lp.DeliveryCallback]] = field(default_factory=list)

    # clock and stop
    def clock(self) -> float:
        return self.now

    def is_set(self) -> bool:
        if self.stop_at is not None and self.now >= self.stop_at:
            self.stopped = True
        return self.stopped

    def wait(self, timeout: float) -> bool:
        self.now += timeout
        return self.is_set()

    # source
    def fetch(self, max_messages: int, timeout: float) -> list[lp.Inbound]:
        assert max_messages == lp.BATCH_SIZE
        if not self.batches:
            self.now += timeout
            self.stopped = True
            return []
        return self.batches.pop(0)

    def commit(self, offsets: lp.Offsets) -> bool:
        if self.commit_failures:
            self.commit_failures -= 1
            raise lp.TransientError("coordinator unavailable")
        self.events.append("commit")
        self.commits.append(dict(offsets))
        return self.commit_result

    # sink
    def send(
        self, topic: str, key: bytes | None, value: bytes, on_done: lp.DeliveryCallback
    ) -> bool:
        if self.refuse_send:
            return False
        self._queued.append((len(self._queued), on_done))
        self.sent.append((topic, key, value))
        self.events.append(f"send:{topic}")
        return True

    def flush(self, timeout: float) -> int:
        plan = (
            self.delivery_errors[self._attempt] if self._attempt < len(self.delivery_errors) else {}
        )
        self._attempt += 1
        for index, callback in self._queued:
            if plan.get(index, "") != "silent":
                callback(plan.get(index))
        self._queued.clear()
        self.events.append("flush")
        return 0

    # store
    def write(self, writes: Sequence[lp.DqWrite]) -> None:
        if self.store_fatal:
            raise lp.FatalError("auth failed")
        if self.store_failures:
            self.store_failures -= 1
            self.now += 0.1
            raise lp.TransientError("connection refused")
        self.events.append("store")
        self.writes.append(list(writes))

    # readings
    def persist(self, readings: Sequence[ev.SensorEvent]) -> lp.PersistResult:
        if self.persist_fatal:
            raise lp.FatalError("sensor_readings insert failed")
        if self.persist_failures:
            self.persist_failures -= 1
            self.now += 0.1
            raise lp.TransientError("MongoDB unavailable or timed out")
        self.events.append("persist")
        self.persisted.append([r.event_id for r in readings])
        return lp.PersistResult(
            inserted=len(readings) - 1, skipped_existing=1, applied=len(readings)
        )

    def run(self) -> lp.RunResult:
        return lp.Processor(self, self, self, self, self, self.clock).run()


def test_routes_raw_and_mirrors_dlq_then_commits() -> None:
    bad = b"not json"
    h = Harness([[_raw(0, _valid(0)), _raw(1, bad, key=None), _dlq(7, PRODUCER_RECORD)]])
    result = h.run()

    assert result.exit_code == 0
    assert [(t, k) for t, k, _ in h.sent] == [(lp.TOPIC_PROCESSED, KEY), (lp.TOPIC_DLQ, None)]
    assert h.sent[0][2] == process_raw(KEY, _valid(0)).processed
    assert json.loads(h.sent[1][2])["issues"] == [{"field": "", "code": "invalid_json"}]
    [[write]] = h.writes
    assert (write.entry.stage, write.partition, write.offset) == ("producer", 0, 7)
    assert h.commits == [{(lp.TOPIC_RAW, 0): 2, (lp.TOPIC_DLQ, 0): 8}]
    assert h.events == [
        "persist",
        "send:sensor.processed",
        "send:sensor.dlq",
        "flush",
        "store",
        "commit",
    ]
    assert h.persisted == [[json.loads(_valid(0))["event_id"]]]
    assert (result.stats.consumed, result.stats.processed, result.stats.rejected) == (3, 1, 1)
    assert result.stats.dq_logged == 1


GOOD = _valid(0)
LONG_MACHINE = "é" * 150_000


@pytest.mark.parametrize(
    ("bad", "key", "code"),
    [
        (GOOD.replace(b'"TP2":1.5', b'"TP2":1' + b"0" * 400), KEY, "non_finite_value"),
        (GOOD.replace(b'"TP2":1.5', b'"TP2":1' + b"0" * 5_000), KEY, "invalid_json"),
        (GOOD.replace(KEY, b"\\ud800"), KEY, "invalid_machine_id"),
        (GOOD.replace(KEY, LONG_MACHINE.encode()), LONG_MACHINE.encode(), "invalid_machine_id"),
        (
            json.dumps(json.loads(GOOD) | {f"f{i}": 1 for i in range(25_000)}).encode(),
            KEY,
            "unexpected_field",
        ),
    ],
    ids=["400 digits", "5000 digits", "surrogate", "long machine", "25000 fields"],
)
def test_a_malformed_message_goes_to_the_dlq_and_does_not_block_the_batch(
    bad: bytes, key: bytes, code: str
) -> None:
    h = Harness([[_raw(0, GOOD), _raw(1, bad, key=key)]])
    result = h.run()

    assert result.exit_code == 0
    assert h.persisted == [[json.loads(GOOD)["event_id"]]]
    [(_, _, processed), (topic, dlq_key, record)] = h.sent
    assert processed == process_raw(KEY, GOOD).processed
    assert topic == lp.TOPIC_DLQ
    assert json.loads(record)["issues"][0]["code"] == code
    assert len(record) + len(dlq_key or b"") < 1_000_000  # librdkafka's default message limit
    assert dq_entry(record).stage == "processor"
    assert h.commits == [{(lp.TOPIC_RAW, 0): 2}]


def _issues(count: int) -> list[ev.ValidationIssue]:
    return [ev.ValidationIssue(f"f{i}", "unexpected_field") for i in range(count)]


def test_logged_issues_are_bounded_and_the_rest_counted() -> None:
    limit = lp.MAX_LOGGED_ISSUES
    assert lp.issue_codes(_issues(limit)) == [f"f{i}:unexpected_field" for i in range(limit)]
    assert lp.issue_codes(_issues(limit + 1)) == [*lp.issue_codes(_issues(limit)), "+1 more"]


@pytest.mark.parametrize(
    ("name", "logged"),
    [
        ("", "<message>"),
        ("sensor_data.TP2", "sensor_data.TP2"),
        ("a\nWARNING forged", r"a\nWARNING forged"),
        ("\x1b[31m", r"\x1b[31m"),
        ("\ud800", r"\ud800"),
        ("x" * 1_000, "x" * 200),
    ],
    ids=["whole message", "sensor", "newline", "escape", "surrogate", "long"],
)
def test_logged_field_names_are_cut_and_escaped(name: str, logged: str) -> None:
    assert lp.issue_codes([ev.ValidationIssue(name, "c")]) == [f"{logged}:c"]


def test_a_hostile_message_logs_one_short_line_and_counts_every_code(
    caplog: pytest.LogCaptureFixture,
) -> None:
    payload = json.loads(GOOD) | {"a\nWARNING forged": 1} | {f"f{i}": 1 for i in range(24_999)}
    payload["source"] = "other"
    with caplog.at_level(logging.INFO):
        stats = Harness([[_raw(0, json.dumps(payload).encode())]]).run().stats
    [record] = [r for r in caplog.records if vars(r).get("event") == "rejected"]
    codes = vars(record)["codes"]
    assert len(codes) == 21 and codes[-1] == "+24981 more"
    assert r"a\nWARNING forged:unexpected_field" in codes
    assert len(record.getMessage().splitlines()) == 1 and len(record.getMessage()) < 1_000
    assert stats.rejected_codes == {"invalid_source": 1, "unexpected_field": 1}


def test_dlq_messages_never_produce_output() -> None:
    h = Harness([[_dlq(0, PRODUCER_RECORD), _dlq(1, b"garbage")]])
    assert h.run().exit_code == 0
    assert h.sent == []
    assert [w.entry.stage for w in h.writes[0]] == ["producer", "unknown"]
    assert h.commits == [{(lp.TOPIC_DLQ, 0): 2}]


def test_commit_offset_is_per_partition_maximum() -> None:
    h = Harness([[_raw(5, _valid(0), partition=1), _raw(3, _valid(1), partition=2)]])
    h.run()
    assert h.commits == [{(lp.TOPIC_RAW, 1): 6, (lp.TOPIC_RAW, 2): 4}]


def test_failed_delivery_is_retried_before_commit() -> None:
    h = Harness([[_raw(0, _valid(0)), _raw(1, _valid(1))]])
    h.delivery_errors = [{1: "Local: Message timed out"}]
    result = h.run()

    assert result.exit_code == 0
    assert h.events == [
        "persist",
        "send:sensor.processed",
        "send:sensor.processed",
        "flush",
        "send:sensor.processed",
        "flush",
        "commit",
    ]
    assert h.sent[2] == h.sent[1]  # only the failed message is resent
    assert result.stats.retries == 1
    assert h.now >= lp.BACKOFF_START_S


class RefusingClient:
    def produce(self, topic: str, *, value: bytes, key: bytes | None, on_delivery: Any) -> None:
        raise KafkaException(KafkaError(KafkaError._TRANSPORT, retriable=True))

    def poll(self, timeout: float) -> int:
        return 0

    def flush(self, timeout: float) -> int:
        return 0


def test_a_refused_produce_stops_the_run_without_committing() -> None:
    h = Harness([[_raw(0, _valid(0))]])
    processor = lp.Processor(h, KafkaSink(RefusingClient(), h), h, h, h, h.clock)
    with pytest.raises(lp.FatalError, match=r"produce to sensor\.processed refused"):
        processor.run()
    assert h.commits == []


def test_unreported_delivery_counts_as_unconfirmed() -> None:
    h = Harness([[_raw(0, _valid(0))]])
    h.delivery_errors = [{0: "silent"}]
    h.run()
    assert h.events.count("send:sensor.processed") == 2
    assert h.events[-1] == "commit"


def _report_deliveries_at(h: Harness, due: float) -> None:
    """No delivery report before the fake time `due`, as while Kafka is down."""
    original = h.flush

    def flush(timeout: float) -> int:
        h.now += timeout
        return len(h._queued) if h.now < due else original(timeout)

    h.flush = flush  # type: ignore[method-assign]


def test_late_delivery_reports_are_awaited_without_a_second_send(
    caplog: pytest.LogCaptureFixture,
) -> None:
    h = Harness([[_raw(0, _valid(0)), _raw(1, _valid(1))]])
    _report_deliveries_at(h, 70.0)
    result = h.run()

    assert result.exit_code == 0 and result.stats.retries == 0
    assert len(h.sent) == 2 and len(h.commits) == 1
    waits = [r.getMessage() for r in caplog.records if "still waiting" in r.getMessage()]
    assert waits == ["still waiting for 2 Kafka delivery reports"] * 2  # after 30 s and 60 s


def test_stop_while_waiting_for_delivery_reports_exits_2_without_commit() -> None:
    h = Harness([[_raw(0, _valid(0))]])
    _report_deliveries_at(h, 1000.0)
    h.stop_at = 5.0
    result = h.run()

    assert result.exit_code == 2 and result.unconfirmed
    assert h.commits == [] and len(h.sent) == 1 and result.stats.retries == 0
    assert h.now <= 5.0 + lp.WAIT_SLICE_S


def test_stop_during_a_confirmed_delivery_still_commits_the_batch() -> None:
    h = Harness([[_raw(0, _valid(0))]])
    h.stop_at = 0.5
    _report_deliveries_at(h, 0.5)  # the stop arrives together with the report
    assert h.run().exit_code == 0
    assert h.commits == [{(lp.TOPIC_RAW, 0): 1}]


def test_store_failure_is_retried_with_backoff_before_commit() -> None:
    h = Harness([[_dlq(0, PRODUCER_RECORD)]])
    h.store_failures = 2
    result = h.run()

    assert result.exit_code == 0
    assert h.events == ["store", "commit"]
    assert result.stats.retries == 2
    assert h.now >= lp.BACKOFF_START_S * 3  # 0.5 s, then 1.0 s


def test_backoff_doubles_up_to_the_cap() -> None:
    h = Harness([[_dlq(0, PRODUCER_RECORD)]])
    h.store_failures = 10
    h.run()
    waited = h.now - 10 * 0.1 - lp.POLL_TIMEOUT_S
    assert waited == pytest.approx(0.5 + 1 + 2 + 4 + 8 + 16 + 30 + 30 + 30 + 30)


def test_stop_during_backoff_exits_2_without_commit() -> None:
    h = Harness([[_dlq(0, PRODUCER_RECORD)], [_raw(0, _valid(0))]])
    h.store_failures = 1000
    h.stop_at = 5.0
    result = h.run()

    assert result.exit_code == 2 and result.unconfirmed
    assert h.commits == [] and h.sent == []
    assert h.now < 5.0 + lp.WAIT_SLICE_S + 0.2


def test_stop_while_send_queue_is_full_exits_2_without_commit() -> None:
    h = Harness([[_raw(0, _valid(0))]])
    h.refuse_send = True
    assert h.run().exit_code == 2
    assert h.commits == []


def test_stop_during_a_batch_finishes_and_commits_it() -> None:
    h = Harness([[_raw(0, _valid(0))], [_raw(1, _valid(1))]])
    original = h.fetch

    def fetch_then_stop(max_messages: int, timeout: float) -> list[lp.Inbound]:
        batch = original(max_messages, timeout)
        h.stopped = True  # e.g. Ctrl+C arrives while this batch is in flight
        return batch

    h.fetch = fetch_then_stop  # type: ignore[method-assign]
    result = h.run()
    assert result.exit_code == 0
    assert h.commits == [{(lp.TOPIC_RAW, 0): 1}]  # the second batch is never fetched


def test_stop_before_any_fetch_exits_cleanly() -> None:
    h = Harness([[_raw(0, _valid(0))]])
    h.stop_at = 0.0
    assert h.run().exit_code == 0
    assert h.commits == [] and h.sent == []


def test_transient_commit_failure_is_retried() -> None:
    h = Harness([[_raw(0, _valid(0))]])
    h.commit_failures = 1
    result = h.run()
    assert h.commits == [{(lp.TOPIC_RAW, 0): 1}]
    assert result.stats.retries == 1


def test_offsets_lost_to_a_rebalance_are_logged_and_processing_continues(
    caplog: pytest.LogCaptureFixture,
) -> None:
    h = Harness([[_raw(0, _valid(0))], [_raw(1, _valid(1))]])
    h.commit_result = False
    with caplog.at_level(logging.WARNING):
        assert h.run().exit_code == 0
    assert len(h.commits) == 2
    assert "redelivered" in caplog.text


def test_fatal_store_error_propagates() -> None:
    h = Harness([[_dlq(0, PRODUCER_RECORD)]])
    h.store_fatal = True
    with pytest.raises(lp.FatalError):
        h.run()
    assert h.commits == []


def test_unexpected_topic_is_skipped_but_committed() -> None:
    h = Harness([[lp.Inbound("other", 0, 4, None, b"x")]])
    assert h.run().exit_code == 0
    assert h.sent == [] and h.commits == [{("other", 0): 5}]


def test_rejections_log_codes_not_values(caplog: pytest.LogCaptureFixture) -> None:
    secret = b'{"leak": "SECRET-VALUE"}'
    h = Harness([[_raw(9, secret)]])
    with caplog.at_level(logging.WARNING):
        h.run()
    assert "sensor.raw[0]@9" in caplog.text and "SECRET-VALUE" not in caplog.text


def test_progress_is_logged_every_interval(caplog: pytest.LogCaptureFixture) -> None:
    batches = [[_raw(i, _valid(i % 60))] for i in range(3)]
    h = Harness(batches)

    original = h.fetch

    def slow_fetch(max_messages: int, timeout: float) -> list[lp.Inbound]:
        h.now += 6.0
        return original(max_messages, timeout)

    h.fetch = slow_fetch  # type: ignore[method-assign]
    with caplog.at_level(logging.INFO):
        h.run()
    progress = [r.getMessage() for r in caplog.records if r.getMessage().startswith("progress")]
    assert progress and "consumed=2" in progress[0]
    assert "applied=2" in progress[0]


def test_rejections_retries_and_progress_carry_fields(caplog: pytest.LogCaptureFixture) -> None:
    two_codes = json.loads(_valid(1))
    two_codes["sensor_data"]["TP2"] = "SECRET-VALUE"
    two_codes["sensor_data"]["TP3"] = "SECRET-VALUE"
    del two_codes["sensor_data"]["H1"]
    h = Harness([[_raw(8, json.dumps(two_codes).encode()), _raw(9, b"SECRET-VALUE")]])
    h.persist_failures = 0
    h.commit_failures = 1
    h.delivery_errors = [{0: "broker down"}]
    original = h.fetch

    def slow_fetch(max_messages: int, timeout: float) -> list[lp.Inbound]:
        h.now += 11.0
        return original(max_messages, timeout)

    h.fetch = slow_fetch  # type: ignore[method-assign]
    with caplog.at_level(logging.INFO):
        stats = h.run().stats
    fields = [vars(r) for r in caplog.records if "event" in vars(r)]
    rejected = [f for f in fields if f["event"] == "rejected"]
    assert [(f["topic"], f["partition"], f["offset"]) for f in rejected] == [
        (lp.TOPIC_RAW, 0, 8),
        (lp.TOPIC_RAW, 0, 9),
    ]
    assert len(rejected[0]["codes"]) == 3
    # Two fields with the same code count the message once.
    assert stats.rejected == 2 and set(stats.rejected_codes.values()) == {1}
    assert len(stats.rejected_codes) == 3
    retries = [f for f in fields if f["event"] == "retry"]
    assert [(f["operation"], f["delay_s"]) for f in retries] == [("delivery", 0.5), ("commit", 0.5)]
    assert (retries[0]["failed"], retries[0]["pending"]) == (1, 2)
    progress = next(f for f in fields if f["event"] == "progress")
    assert (progress["consumed"], progress["rejected"], progress["retries"]) == (2, 2, 2)
    assert progress["rejected_codes"] == stats.rejected_codes
    assert 0 < progress["rate"] < 1
    assert "SECRET-VALUE" not in str(fields)


def test_applied_events_are_counted_in_the_stats() -> None:
    h = Harness([[_raw(0, _valid(0)), _raw(1, _valid(1))], [_raw(2, _valid(2))]])
    result = h.run()
    assert result.stats.applied == 3


# ------------------------------------------------------------------ persistence


def test_readings_are_persisted_before_anything_is_published() -> None:
    h = Harness([[_raw(0, _valid(0)), _raw(1, b"bad", key=None), _raw(2, _valid(1))]])
    result = h.run()

    assert h.events[0] == "persist"
    assert h.persisted == [[json.loads(_valid(s))["event_id"] for s in (0, 1)]]  # valid only
    stats = result.stats
    assert (stats.stored, stats.skipped_existing, stats.already_done) == (1, 1, 0)
    assert "stored=1 skipped_existing=1 already_done=0" in stats.line(0.0)


def test_persist_failure_is_retried_with_nothing_published_or_committed() -> None:
    h = Harness([[_raw(0, _valid(0))]])
    h.persist_failures = 2
    result = h.run()

    assert result.exit_code == 0
    assert result.stats.retries == 2
    assert h.events == ["persist", "send:sensor.processed", "flush", "commit"]
    assert h.now >= lp.BACKOFF_START_S * 3


def test_stop_during_a_persist_retry_exits_2_without_publishing_or_committing() -> None:
    h = Harness([[_raw(0, _valid(0))]])
    h.persist_failures = 100
    h.stop_at = 5.0
    result = h.run()

    assert result.exit_code == 2
    assert h.sent == [] and h.commits == []


def test_fatal_persist_error_propagates_before_any_output() -> None:
    h = Harness([[_raw(0, _valid(0))]])
    h.persist_fatal = True
    with pytest.raises(lp.FatalError, match="insert failed"):
        h.run()
    assert h.sent == [] and h.commits == []


def test_batches_without_valid_readings_skip_persistence() -> None:
    h = Harness([[_dlq(0, PRODUCER_RECORD)], [_raw(0, b"bad", key=None)]])
    assert h.run().exit_code == 0
    assert "persist" not in h.events
    assert len(h.commits) == 2

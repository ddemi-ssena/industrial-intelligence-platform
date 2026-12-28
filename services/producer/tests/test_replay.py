import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

import pandas as pd
import pytest
from iip_core import events
from iip_dataset import schema
from iip_producer import replay as rp

START = datetime(2020, 2, 1)


def _values(**overrides: float) -> dict[str, float]:
    values = dict.fromkeys(events.ANALOG_SENSORS, 1.5)
    values.update(dict.fromkeys(events.DIGITAL_SENSORS, 0.0))
    values.update(overrides)
    return values


def _row(seconds: float, index: int = 0, **overrides: float) -> rp.SourceRow:
    time = START + timedelta(seconds=seconds)
    return rp.SourceRow(index, time.strftime("%Y-%m-%d %H:%M:%S"), time, _values(**overrides))


def _rows(*seconds: float) -> list[rp.SourceRow]:
    return [_row(s, index=i * 10) for i, s in enumerate(seconds)]


class FakeTime:
    """A clock plus a stop signal: `wait` advances the clock instead of sleeping."""

    def __init__(self, stop_at: float | None = None) -> None:
        self.now = 100.0
        self.stop_at = stop_at
        self.requested = False
        self.waits: list[float] = []

    def clock(self) -> float:
        return self.now

    def is_set(self) -> bool:
        return self.requested or (self.stop_at is not None and self.now >= self.stop_at)

    def wait(self, timeout: float | None = None) -> bool:
        assert timeout is not None and timeout > 0
        self.waits.append(timeout)
        self.now += timeout
        return self.is_set()


@dataclass
class Sent:
    topic: str
    key: bytes
    value: bytes
    callback: rp.DeliveryCallback


@dataclass
class FakeSink:
    time: FakeTime
    fail_positions: set[int] = field(default_factory=set)
    unconfirmed_positions: set[int] = field(default_factory=set)
    refuse_at: int | None = None
    publish_cost_s: dict[int, float] = field(default_factory=dict)
    sent: list[Sent] = field(default_factory=list)
    flushed: list[float] = field(default_factory=list)
    _queued: list[tuple[int, Sent]] = field(default_factory=list)

    def publish(
        self, topic: str, key: bytes, value: bytes, on_delivery: rp.DeliveryCallback
    ) -> bool:
        position = len(self.sent)
        if self.refuse_at == position:
            return False
        self.time.now += self.publish_cost_s.get(position, 0.0)
        message = Sent(topic, key, value, on_delivery)
        self.sent.append(message)
        self._queued.append((position, message))
        return True

    def _deliver(self) -> None:
        for position, message in self._queued:
            if position in self.unconfirmed_positions:
                continue
            message.callback("timed out" if position in self.fail_positions else None)
        self._queued = [(p, m) for p, m in self._queued if p in self.unconfirmed_positions]

    def poll(self, timeout: float) -> None:
        self._deliver()

    def flush(self, timeout: float) -> int:
        self.flushed.append(timeout)
        self._deliver()
        return len(self._queued)


def _run(
    rows: list[rp.SourceRow], pacer: rp.Pacer, sink: FakeSink | None = None, **kwargs: Any
) -> tuple[rp.ReplayResult, FakeSink, FakeTime]:
    time = sink.time if sink else FakeTime(**kwargs)
    sink = sink or FakeSink(time)
    result = rp.replay(rows, sink, pacer, clock=time.clock, stop=time)
    return result, sink, time


def _timestamps(sink: FakeSink) -> list[str]:
    return [json.loads(s.value)["timestamp"] for s in sink.sent if s.topic == rp.TOPIC_RAW]


# ------------------------------------------------------------------- pacing


def test_pacer_offsets() -> None:
    assert rp.Pacer(speed=1.0).offset(5, 50.0) == 50.0
    assert rp.Pacer(speed=60.0).offset(5, 48 * 3600.0) == 48 * 60.0
    assert rp.Pacer(speed=None).offset(5, 50.0) == 0.0
    assert rp.Pacer(speed=None, interval=0.5).offset(4, 9999.0) == 2.0
    assert rp.Pacer(speed=1.0).follows_source
    assert not rp.Pacer(speed=None).follows_source
    assert not rp.Pacer(speed=None, interval=1.0).follows_source


def test_real_time_waits_for_source_deltas_and_keeps_order() -> None:
    result, sink, time = _run(_rows(0, 10, 19, 30), rp.Pacer(speed=1.0))

    assert _timestamps(sink) == [
        "2020-02-01T00:00:00Z",
        "2020-02-01T00:00:10Z",
        "2020-02-01T00:00:19Z",
        "2020-02-01T00:00:30Z",
    ]
    assert time.now == pytest.approx(130.0)
    assert max(time.waits) <= rp.WAIT_SLICE_S
    assert all(s.key == events.DEFAULT_MACHINE_ID.encode() for s in sink.sent)
    assert (result.rows_read, result.published, result.dlq, result.delivered) == (4, 4, 0, 4)
    assert (result.failed, result.unconfirmed, result.stopped, result.resume_from) == (
        0,
        0,
        False,
        None,
    )
    assert result.elapsed_s == pytest.approx(30.0)
    assert result.exit_code == 0


def test_accelerated_scales_a_long_gap() -> None:
    _, sink, time = _run(_rows(0, 10, 10 + 48 * 3600), rp.Pacer(speed=60.0))

    assert len(sink.sent) == 3
    assert time.now == pytest.approx(100.0 + (10 + 48 * 3600) / 60)


def test_fixed_interval_ignores_source_time() -> None:
    _, _, time = _run(_rows(0, 1, 5000), rp.Pacer(speed=None, interval=2.0))
    assert time.now == pytest.approx(104.0)


def test_max_speed_never_waits() -> None:
    _, sink, time = _run(_rows(0, 10, 3600 * 30), rp.Pacer(speed=None))
    assert time.waits == [] and len(sink.sent) == 3


def test_behind_schedule_sends_at_once_without_catch_up() -> None:
    time = FakeTime()
    sink = FakeSink(time, publish_cost_s={0: 25.0})

    _run(_rows(0, 10, 20, 40), rp.Pacer(speed=1.0), sink)

    # Row 1 (due +10) and row 2 (due +20) are overdue after the 25 s publish: no wait.
    # Row 3 is due at +40, so the only wait is 15 s, and no negative waits happen.
    assert sum(time.waits) == pytest.approx(15.0)
    assert time.now == pytest.approx(140.0)


def test_long_gap_is_logged_before_waiting(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="iip_producer.replay")

    _run(_rows(0, 10, 10 + 3 * 3600), rp.Pacer(speed=60.0))

    gap_logs = [r.getMessage() for r in caplog.records if "dataset gap" in r.getMessage()]
    assert gap_logs == [
        "dataset gap of 3.00 h (2020-02-01 00:00:10 -> 2020-02-01 03:00:10): "
        "waiting 180 s at speed 60x"
    ]


def test_short_gaps_and_max_speed_are_not_logged(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="iip_producer.replay")
    _run(_rows(0, 3000), rp.Pacer(speed=1.0))
    _run(_rows(0, 10 * 3600), rp.Pacer(speed=None))
    assert not [r for r in caplog.records if "dataset gap" in r.getMessage()]


# ---------------------------------------------------------------- selection


def _frame(seconds: list[int], indexes: list[int] | None = None) -> pd.DataFrame:
    times = [START + timedelta(seconds=s) for s in seconds]
    df = pd.DataFrame(
        {
            schema.INDEX_COLUMN: indexes or [i * 10 for i in range(len(seconds))],
            schema.TIMESTAMP_COLUMN: [t.strftime("%Y-%m-%d %H:%M:%S") for t in times],
            schema.TIMESTAMP_PARSED_COLUMN: pd.to_datetime(times),
        }
    )
    for name, value in _values().items():
        df[name] = value
    return df


def test_select_rows_bounds_and_limit() -> None:
    df = _frame([0, 10, 20, 30, 40])

    picked = rp.select_rows(df, "2020-02-01 00:00:10", "2020-02-01 00:00:30", None)
    assert picked[schema.TIMESTAMP_COLUMN].tolist() == [
        "2020-02-01 00:00:10",
        "2020-02-01 00:00:20",
        "2020-02-01 00:00:30",
    ]
    assert len(rp.select_rows(df, "2020-02-01 00:00:10", None, 2)) == 2


def test_select_rows_sorts_unordered_input(caplog: pytest.LogCaptureFixture) -> None:
    df = _frame([20, 0, 10, 10], indexes=[1, 2, 4, 3])

    picked = rp.select_rows(df)

    assert picked[schema.INDEX_COLUMN].tolist() == [2, 3, 4, 1]
    assert "not in time order" in caplog.text


def test_iter_rows_yields_typed_rows() -> None:
    rows = list(rp.iter_rows(_frame([0, 10])))
    assert rows[1].index == 10
    assert rows[1].timestamp == "2020-02-01 00:00:10"
    assert rows[1].time == datetime(2020, 2, 1, 0, 0, 10)
    assert rows[1].values == _values()


# ---------------------------------------------------------------------- DLQ


def test_bad_row_goes_to_dlq_and_replay_continues() -> None:
    rows = [_row(0, index=0), _row(10, index=10, LPS=0.5, TP2=float("nan")), _row(20, index=20)]

    result, sink, _ = _run(rows, rp.Pacer(speed=None))

    assert [s.topic for s in sink.sent] == [rp.TOPIC_RAW, rp.TOPIC_DLQ, rp.TOPIC_RAW]
    assert sink.sent[1].key == events.DEFAULT_MACHINE_ID.encode()
    envelope = json.loads(sink.sent[1].value)
    assert list(envelope) == [
        "stage",
        "issues",
        "machine_id",
        "source_row",
        "source_timestamp",
        "original",
    ]
    assert envelope["stage"] == "producer"
    assert envelope["issues"] == [
        {"field": "sensor_data.TP2", "code": "non_finite_value"},
        {"field": "sensor_data.LPS", "code": "invalid_digital_value"},
    ]
    assert envelope["source_row"] == 10
    assert envelope["source_timestamp"] == "2020-02-01 00:00:10"
    assert list(envelope["original"]) == list(events.SENSOR_NAMES)
    assert envelope["original"]["TP2"] is None and envelope["original"]["LPS"] == 0.5
    assert (result.published, result.dlq, result.delivered, result.exit_code) == (2, 1, 3, 0)


def test_a_rejected_row_is_an_event(caplog: pytest.LogCaptureFixture) -> None:
    _run([_row(10, index=10, LPS=0.5)], rp.Pacer(speed=None))
    [fields] = [vars(r) for r in caplog.records if vars(r).get("event") == "rejected"]
    assert (fields["row"], fields["source_timestamp"]) == (10, "2020-02-01 00:00:10")
    assert (fields["topic"], fields["codes"]) == (
        rp.TOPIC_DLQ,
        ["sensor_data.LPS:invalid_digital_value"],
    )


def test_dlq_envelope_is_deterministic() -> None:
    row = _row(0, LPS=2.0)
    issues = events.row_to_event(row.timestamp, row.values).issues
    assert rp.dlq_envelope(row, issues, "M") == rp.dlq_envelope(row, issues, "M")


# ------------------------------------------------------- stopping and failure


def test_stop_during_wait_ends_replay_and_still_flushes() -> None:
    result, sink, _ = _run(_rows(0, 10, 20), rp.Pacer(speed=1.0), stop_at=105.0)

    assert len(sink.sent) == 1
    assert sink.flushed == [rp.FLUSH_TIMEOUT_S]
    assert result.stopped
    assert result.resume_from == "2020-02-01 00:00:10"
    assert result.exit_code == 0


def test_stop_while_queue_is_full_exits_publish_retry() -> None:
    time = FakeTime()
    sink = FakeSink(time, refuse_at=1)

    result, _, _ = _run(_rows(0, 10, 20), rp.Pacer(speed=None), sink)

    assert result.stopped and result.rows_read == 1
    assert result.resume_from == "2020-02-01 00:00:10"
    assert result.exit_code == 0


def test_delivery_failure_stops_reading_and_reports_earliest_failed_row() -> None:
    time = FakeTime()
    sink = FakeSink(time, fail_positions={1})

    result, _, _ = _run(_rows(0, 10, 20, 30), rp.Pacer(speed=None), sink)

    assert result.rows_read == 2
    assert (result.delivered, result.failed) == (1, 1)
    assert result.resume_from == "2020-02-01 00:00:10"
    assert result.exit_code == 2


def test_dlq_delivery_failure_is_treated_the_same() -> None:
    time = FakeTime()
    sink = FakeSink(time, fail_positions={1})
    rows = [_row(0), _row(10, LPS=3.0), _row(20)]

    result, _, _ = _run(rows, rp.Pacer(speed=None), sink)

    assert sink.sent[1].topic == rp.TOPIC_DLQ
    assert result.failed == 1 and result.exit_code == 2
    assert result.resume_from == "2020-02-01 00:00:10"


def test_unconfirmed_after_final_flush_exits_2_with_earliest_pending() -> None:
    time = FakeTime()
    sink = FakeSink(time, unconfirmed_positions={2, 3})

    result, _, _ = _run(_rows(0, 10, 20, 30), rp.Pacer(speed=None), sink)

    assert result.rows_read == 4 and result.unconfirmed == 2
    assert result.resume_from == "2020-02-01 00:00:20"
    assert result.exit_code == 2


def test_tracker_prefers_the_earliest_position() -> None:
    tracker = rp.DeliveryTracker()
    first = tracker.track(0, "a", rp.TOPIC_RAW)
    tracker.track(1, "b", rp.TOPIC_RAW)
    tracker.track(2, "c", rp.TOPIC_RAW)("boom")
    assert tracker.earliest_unconfirmed() == "a"
    first(None)
    assert tracker.earliest_unconfirmed() == "b"
    assert (tracker.delivered, tracker.failed, tracker.unconfirmed) == (1, 1, 1)

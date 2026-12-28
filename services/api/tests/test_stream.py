"""Unit tests of the SSE relay generator, with a fake subscription."""

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import pytest
from iip_api import live
from redis.exceptions import ConnectionError as RedisConnectionError

IDLE = object()


class _Clock:
    """Replaces the `time` module inside `iip_api.live`; only an idle wait moves it."""

    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now


class _Subscription:
    """Returns the queued items in order. `IDLE` moves the clock on by `timeout`, like an idle
    channel, and returns `None`; `None` returns at once, like an ignored subscribe confirmation."""

    def __init__(self, *items: Any, clock: _Clock | None = None) -> None:
        self.items = list(items)
        self.clock = clock or _Clock()

    async def get_message(
        self, ignore_subscribe_messages: bool = False, timeout: float | None = None
    ) -> dict[str, Any] | None:
        if not self.items:
            raise RedisConnectionError("closed")
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        if item is IDLE:
            self.clock.now += timeout or 0
            return None
        return item  # type: ignore[no-any-return]


async def _collect(stream: AsyncIterator[str]) -> list[str]:
    return [chunk async for chunk in stream]


def _run(subscription: _Subscription, keepalive_s: float = 60.0) -> list[str]:
    chunks = asyncio.run(_collect(live.sse_events(subscription, keepalive_s)))
    assert chunks[0] == ": connected\n\n"  # sent at once, so a proxy passes the response on
    return chunks[1:]


def test_a_message_becomes_one_reading_event() -> None:
    data = b'{"total_events": 1, "newer": true}'
    chunks = _run(_Subscription({"type": "message", "data": data}))
    assert chunks == ['event: reading\ndata: {"total_events": 1, "newer": true}\n\n']


def test_a_keepalive_is_sent_when_the_channel_is_idle(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = _Clock()
    monkeypatch.setattr(live, "time", clock)  # not `time.monotonic`: asyncio uses that one
    chunks = _run(_Subscription(None, IDLE, IDLE, clock=clock), keepalive_s=15.0)
    assert chunks == [": keepalive\n\n", ": keepalive\n\n"]  # none for the early `None`
    assert clock.now == 30.0


def test_no_keepalive_before_the_interval() -> None:
    assert _run(_Subscription(None, None), keepalive_s=60.0) == []


def test_messages_that_are_not_utf8_or_not_bytes_are_skipped() -> None:
    chunks = _run(
        _Subscription(
            {"type": "message", "data": b"\xff\xfe"},
            {"type": "message", "data": 1},
            {"type": "message", "data": b"{}"},
        )
    )
    assert chunks == ["event: reading\ndata: {}\n\n"]


def test_a_redis_error_ends_the_stream_without_raising() -> None:
    chunks = _run(_Subscription({"data": b"{}"}, RedisConnectionError("down"), {"data": b"x"}))
    assert chunks == ["event: reading\ndata: {}\n\n"]


def test_multiline_data_gets_one_data_field_per_line() -> None:
    assert live.sse_reading("a\nb") == "event: reading\ndata: a\ndata: b\n\n"


def test_an_anomaly_message_becomes_an_anomaly_event() -> None:
    data = b'{"anomaly_count":7,"anomaly_id":"anomaly:mp3-x","score":0.73}'
    chunks = _run(_Subscription({"type": "message", "data": data}))
    assert chunks == [f"event: anomaly\ndata: {data.decode()}\n\n"]


def test_other_messages_stay_reading_events_verbatim() -> None:
    texts = ['{"total_events": 1, "newer": true}', "not json", '["anomaly_id"]', '"anomaly_id"']
    chunks = _run(_Subscription(*({"type": "message", "data": t.encode()} for t in texts)))
    assert chunks == [f"event: reading\ndata: {t}\n\n" for t in texts]

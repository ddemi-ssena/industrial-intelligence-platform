"""Unit tests of the SSE relay generator, with a fake subscription."""

import asyncio
from collections.abc import AsyncIterator
from typing import Any

from iip_api import live
from redis.exceptions import ConnectionError as RedisConnectionError

IDLE = object()


class _Subscription:
    """Returns the queued items in order. `IDLE` waits `timeout` like an idle channel and returns
    `None`; `None` returns at once, like an ignored subscribe confirmation."""

    def __init__(self, *items: Any) -> None:
        self.items = list(items)

    async def get_message(
        self, ignore_subscribe_messages: bool = False, timeout: float | None = None
    ) -> dict[str, Any] | None:
        if not self.items:
            raise RedisConnectionError("closed")
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        if item is IDLE:
            await asyncio.sleep(timeout or 0)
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


def test_a_keepalive_is_sent_when_the_channel_is_idle() -> None:
    chunks = _run(_Subscription(IDLE, IDLE), keepalive_s=0.01)
    assert chunks == [": keepalive\n\n", ": keepalive\n\n"]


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

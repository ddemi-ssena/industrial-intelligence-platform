"""Reads of the Redis live state (docs/redis.md) and the SSE relay of `live:events`, whose
messages are the processor's reading deltas and the scorer's anomalies.

Everything here only reads. Values are parsed strictly: anything the processor's apply script
or the rebuild could not have written is `InvalidLiveStateError`, which the API reports as 503
with a pointer to `iip-live-state`.
"""

import json
import logging
import math
import re
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any, Final, Protocol

from iip_core.events import ANALOG_SENSORS, DIGITAL_SENSORS
from redis import Redis
from redis.exceptions import RedisError

CHANNEL: Final = "live:events"
KEEPALIVE_S: Final = 15.0
CONNECTED: Final = ": connected\n\n"

_COUNT = re.compile(r"0|[1-9][0-9]{0,18}")
_VERSION = re.compile(r"[1-9][0-9]{0,18}")
_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z")
_DIGITAL = {"0": 0, "1": 1}

log = logging.getLogger("iip_api.live")


class InvalidLiveStateError(Exception):
    """A Redis value the processor could not have written; the message names it."""


def _text(value: bytes, what: str) -> str:
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise InvalidLiveStateError(f"{what} is not UTF-8") from exc


def _count(value: bytes | None, what: str) -> int | None:
    if value is None:
        return None
    text = _text(value, what)
    if not _COUNT.fullmatch(text) or int(text) >= 2**63:
        raise InvalidLiveStateError(f"{what} is not a non-negative integer")
    return int(text)


def version(value: bytes | None) -> int:
    """The state version from `state:version`; a missing key means 1."""
    if value is None:
        return 1
    text = _text(value, "state:version")
    if not _VERSION.fullmatch(text) or int(text) >= 2**63:
        raise InvalidLiveStateError("state:version is not a positive integer")
    return int(text)


def _iso_ms(epoch_ms: int) -> str:
    try:
        moment = datetime.fromtimestamp(epoch_ms / 1000, UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise InvalidLiveStateError("last_update is out of range") from exc
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{epoch_ms % 1000:03d}Z"


def _reading(fields: Mapping[bytes, bytes]) -> dict[str, Any]:
    values = {_text(k, "latest_reading"): _text(v, "latest_reading") for k, v in fields.items()}
    missing = [n for n in ("event_id", "timestamp", "processing_version") if not values.get(n)]
    missing += [n for n in (*ANALOG_SENSORS, *DIGITAL_SENSORS) if n not in values]
    if missing:
        raise InvalidLiveStateError(f"latest_reading lacks {', '.join(missing)}")
    if not _TIMESTAMP.fullmatch(values["timestamp"]):
        raise InvalidLiveStateError("latest_reading timestamp is malformed")
    sensors: dict[str, float | int] = {}
    for name in ANALOG_SENSORS:
        try:
            number = float(values[name])
        except ValueError as exc:
            raise InvalidLiveStateError(f"latest_reading {name} is not a number") from exc
        if not math.isfinite(number):
            raise InvalidLiveStateError(f"latest_reading {name} is not finite")
        sensors[name] = number
    for name in DIGITAL_SENSORS:
        if values[name] not in _DIGITAL:
            raise InvalidLiveStateError(f"latest_reading {name} is not 0 or 1")
        sensors[name] = _DIGITAL[values[name]]
    return {
        "event_id": values["event_id"],
        "timestamp": values["timestamp"],
        "processing_version": values["processing_version"],
        "sensors": sensors,
    }


def build_status(
    machine_id: str,
    online: bool,
    total: bytes | None,
    last_update: bytes | None,
    latest: Mapping[bytes, bytes],
    anomalies: bytes | None = None,
) -> dict[str, Any]:
    """The status response from the raw Redis values (pure; raises `InvalidLiveStateError`)."""
    last_ms = _count(last_update, "last_update")
    return {
        "machine_id": machine_id,
        "status": "online" if online else "offline",
        "total_events": _count(total, "total_events") or 0,
        "anomaly_count": _count(anomalies, "anomaly_count") or 0,
        "last_update": None if last_ms is None else _iso_ms(last_ms),
        "latest_reading": _reading(latest) if latest else None,
    }


def read_status(redis: Redis, machine_id: str) -> dict[str, Any]:
    """Read one machine's live state; raises `RedisError` or `InvalidLiveStateError`."""
    raw = redis.get("state:version")  # bytes: the client never sets decode_responses
    prefix = f"v{version(raw.encode() if isinstance(raw, str) else raw)}:"
    machine = f"{prefix}machine:{machine_id}:"
    pipe = redis.pipeline(transaction=False)
    pipe.exists(machine + "status")
    pipe.get(prefix + "dashboard:total_events")
    pipe.get(prefix + "dashboard:last_update")
    pipe.hgetall(machine + "latest_reading")
    pipe.get(machine + "anomaly_count")
    online, total, last_update, latest, anomalies = pipe.execute()
    return build_status(machine_id, bool(online), total, last_update, latest, anomalies)


def read_summary(redis: Redis, machine_ids: Sequence[str]) -> dict[str, Any]:
    """The live part of the dashboard summary; raises `RedisError` or `InvalidLiveStateError`."""
    raw = redis.get("state:version")
    prefix = f"v{version(raw.encode() if isinstance(raw, str) else raw)}:"
    pipe = redis.pipeline(transaction=False)
    pipe.get(prefix + "dashboard:total_events")
    pipe.get(prefix + "dashboard:anomaly_count")
    pipe.get(prefix + "dashboard:last_update")
    for machine_id in machine_ids:
        pipe.exists(f"{prefix}machine:{machine_id}:status")
    total, anomalies, last_update, *online = pipe.execute()
    last_ms = _count(last_update, "last_update")
    return {
        "total_events": _count(total, "total_events") or 0,
        "anomaly_count": _count(anomalies, "dashboard anomaly_count") or 0,
        "last_update": None if last_ms is None else _iso_ms(last_ms),
        "machines": [
            {"machine_id": m, "status": "online" if up else "offline"}
            for m, up in zip(machine_ids, online, strict=True)
        ],
    }


class Subscription(Protocol):
    async def get_message(
        self, ignore_subscribe_messages: bool = ..., timeout: float | None = ...
    ) -> dict[str, Any] | None: ...


def sse_event(name: str, data: str) -> str:
    """One SSE event; every line of `data` gets its own `data:` field."""
    lines = "".join(f"data: {line}\n" for line in data.splitlines() or [""])
    return f"event: {name}\n{lines}\n"


def sse_reading(data: str) -> str:
    """One SSE `reading` event."""
    return sse_event("reading", data)


def event_name(text: str) -> str:
    """`anomaly` for the scorer's messages (a JSON object with `anomaly_id`), otherwise
    `reading`: the processor's deltas, and anything else, are relayed as before."""
    try:
        payload = json.loads(text)
    except ValueError:
        return "reading"
    return "anomaly" if isinstance(payload, dict) and "anomaly_id" in payload else "reading"


async def sse_events(
    subscription: Subscription, keepalive_s: float = KEEPALIVE_S
) -> AsyncIterator[str]:
    """Open with a `connected` comment, then relay each published message as an `anomaly` or
    `reading` event (`event_name`), with a keepalive comment whenever nothing was sent for
    `keepalive_s`. Ends (without raising) on a Redis error.

    The opening comment gets the response under way at once. A proxy can hold the headers until
    the first body chunk: through the Vite dev proxy, without it, the browser saw the stream open
    only with the first keepalive, 15 s later."""
    yield CONNECTED
    last_sent = time.monotonic()
    try:
        while True:
            wait = max(0.0, keepalive_s - (time.monotonic() - last_sent))
            message = await subscription.get_message(ignore_subscribe_messages=True, timeout=wait)
            if message is None:
                if time.monotonic() - last_sent >= keepalive_s:
                    last_sent = time.monotonic()
                    yield ": keepalive\n\n"
                continue
            data = message.get("data")
            if not isinstance(data, bytes):
                continue
            try:
                text = data.decode("utf-8")
            except UnicodeDecodeError:
                log.warning("skipped a %s message that is not UTF-8", CHANNEL)
                continue
            last_sent = time.monotonic()
            yield sse_event(event_name(text), text)
    except RedisError as exc:
        log.warning("live stream ended: Redis %s", type(exc).__name__)

"""Anomaly records from MongoDB `machine_events` (docs/api.md), read only.

The scorer writes one record per flagged reading (`iip_core.anomalies.anomaly_document`). Two
machines can have an anomaly at the same timestamp, so pages are keyed on `(timestamp, _id)`, and
the cursor is that pair, base64url-encoded so clients treat it as opaque.

`build_page` and the cursor codec are pure; `read_page` only builds the query around them.
"""

import base64
import binascii
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Final

from iip_core.events import parse_wire_timestamp, wire_timestamp
from pymongo import ASCENDING, DESCENDING
from pymongo.collection import Collection

from iip_api.history import Order, sensors

EVENTS: Final = "machine_events"
ANOMALY: Final = "anomaly"
ID_PREFIX: Final = "anomaly:"


class InvalidAnomalyError(Exception):
    """A stored record the scorer could not have written."""


class MalformedCursorError(ValueError):
    """A `cursor` that this API did not produce."""


@dataclass(frozen=True)
class Cursor:
    timestamp: datetime
    anomaly_id: str


@dataclass(frozen=True)
class Page:
    items: list[dict[str, Any]]
    next_cursor: str | None


def encode_cursor(timestamp: str, anomaly_id: str) -> str:
    raw = f"{timestamp}|{anomaly_id}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(text: str) -> Cursor:
    try:
        raw = base64.urlsafe_b64decode(text + "=" * (-len(text) % 4)).decode("utf-8")
    except (binascii.Error, UnicodeDecodeError, ValueError) as exc:
        raise MalformedCursorError(text) from exc
    stamp, sep, anomaly_id = raw.partition("|")
    parsed = parse_wire_timestamp(stamp)
    if not sep or parsed is None or not anomaly_id.startswith(ID_PREFIX):
        raise MalformedCursorError(text)
    return Cursor(parsed, anomaly_id)


def _text(doc: Mapping[str, Any], name: str, label: str) -> str:
    value = doc.get(name)
    if not isinstance(value, str) or not value:
        raise InvalidAnomalyError(f"anomaly {label!r} has no {name}")
    return value


def item(doc: Mapping[str, Any]) -> dict[str, Any]:
    """The API shape of one stored anomaly record."""
    anomaly_id = doc.get("_id")
    if not isinstance(anomaly_id, str) or not anomaly_id.startswith(ID_PREFIX):
        raise InvalidAnomalyError(f"anomaly {anomaly_id!r} has an invalid _id")
    ts = doc.get("timestamp")
    if not isinstance(ts, datetime) or ts.utcoffset() != timedelta(0):
        raise InvalidAnomalyError(f"anomaly {anomaly_id!r} has no UTC timestamp")
    score = doc.get("score")
    if isinstance(score, bool) or not isinstance(score, int | float) or not math.isfinite(score):
        raise InvalidAnomalyError(f"anomaly {anomaly_id!r} has no finite score")
    data = doc.get("sensor_data")
    if not isinstance(data, Mapping):
        raise InvalidAnomalyError(f"anomaly {anomaly_id!r} has no sensor_data")
    try:
        values = sensors(data)
    except ValueError as exc:
        raise InvalidAnomalyError(f"anomaly {anomaly_id!r} {exc}") from exc
    return {
        "anomaly_id": anomaly_id,
        "event_id": _text(doc, "event_id", anomaly_id),
        "machine_id": _text(doc, "machine_id", anomaly_id),
        "timestamp": wire_timestamp(ts),
        "score": float(score),
        "model_name": _text(doc, "model_name", anomaly_id),
        "model_version": _text(doc, "model_version", anomaly_id),
        "sensors": values,
    }


def build_page(docs: Iterable[Mapping[str, Any]], limit: int) -> Page:
    """Up to `limit` anomalies from records sorted by `(timestamp, _id)`; one record beyond the
    page only proves that `next_cursor` is needed."""
    items: list[dict[str, Any]] = []
    more = False
    for doc in docs:
        if len(items) == limit:
            more = True
            break
        items.append(item(doc))
    last = items[-1] if more and items else None
    cursor = None if last is None else encode_cursor(last["timestamp"], last["anomaly_id"])
    return Page(items, cursor)


def read_page(
    events: Collection[dict[str, Any]],
    *,
    order: Order,
    limit: int,
    machine_id: str | None = None,
    start: datetime | None = None,
    end: datetime | None = None,
    min_score: float | None = None,
    cursor: Cursor | None = None,
) -> Page:
    """One page of anomaly records; raises `PyMongoError` or `InvalidAnomalyError`."""
    query: dict[str, Any] = {"event_type": ANOMALY}
    if machine_id is not None:
        query["machine_id"] = machine_id
    window: dict[str, datetime] = {}
    if start is not None:
        window["$gte"] = start
    if end is not None:
        window["$lte"] = end
    if window:
        query["timestamp"] = window
    if min_score is not None:
        query["score"] = {"$gte": min_score}
    if cursor is not None:
        op = "$lt" if order == "desc" else "$gt"
        query["$or"] = [
            {"timestamp": {op: cursor.timestamp}},
            {"timestamp": cursor.timestamp, "_id": {op: cursor.anomaly_id}},
        ]
    direction = DESCENDING if order == "desc" else ASCENDING
    found = (
        events.find(query)
        .sort([("timestamp", direction), ("_id", direction)])
        .batch_size(limit + 1)
    )
    try:
        return build_page(found, limit)
    finally:
        found.close()

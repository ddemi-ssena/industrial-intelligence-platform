"""Stored readings from MongoDB `sensor_readings` (docs/api.md), read only.

A reading can rarely have more than one identical physical copy, so every read collapses copies on
`event_id` to the canonical one: the lowest `token`, then the lowest `_id` (ADR-0002). One machine
has one reading per timestamp (the `event_id` is derived from both, ADR-0004), so the timestamp is
an exact pagination keyset and the copies of one reading arrive next to each other.

`build_page` is pure; `read_page` and `bounds` only build the queries around it.
"""

import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Final, Literal

from iip_core.events import ANALOG_SENSORS, DIGITAL_SENSORS, wire_timestamp
from pymongo import ASCENDING, DESCENDING
from pymongo.collection import Collection

READINGS: Final = "sensor_readings"

Order = Literal["asc", "desc"]


class InvalidReadingError(Exception):
    """A stored document the processor's write path could not have produced."""


@dataclass(frozen=True)
class Page:
    items: list[dict[str, Any]]
    next_cursor: str | None


def _timestamp(doc: Mapping[str, Any]) -> str:
    ts = doc.get("timestamp")
    if not isinstance(ts, datetime) or ts.utcoffset() != timedelta(0):
        raise InvalidReadingError(f"reading {doc.get('event_id')!r} has no UTC timestamp")
    return wire_timestamp(ts)


def _event_id(doc: Mapping[str, Any]) -> str:
    event_id = doc.get("event_id")
    if not isinstance(event_id, str) or not event_id:
        raise InvalidReadingError(f"a reading {doc.get('_id')!r} has no event_id")
    return event_id


def _rank(doc: Mapping[str, Any]) -> tuple[int, Any]:
    token = doc.get("token")
    if isinstance(token, bool) or not isinstance(token, int) or token < 1:
        raise InvalidReadingError(f"reading {doc.get('event_id')!r} has an invalid token")
    return token, doc.get("_id")


def item(doc: Mapping[str, Any]) -> dict[str, Any]:
    """The API shape of one stored reading, like the status endpoint's `latest_reading`."""
    event_id = _event_id(doc)
    version = doc.get("processing_version")
    if not isinstance(version, str):
        raise InvalidReadingError(f"reading {event_id!r} has no processing_version")
    try:
        values = sensors(doc)
    except ValueError as exc:
        raise InvalidReadingError(f"reading {event_id!r} {exc}") from exc
    return {
        "event_id": event_id,
        "timestamp": _timestamp(doc),
        "processing_version": version,
        "sensors": values,
    }


def sensors(values: Mapping[str, Any]) -> dict[str, float | int]:
    """The 15 sensors from stored values: analogs as finite floats, digitals as `0`/`1`.
    Raises `ValueError` naming the first bad sensor."""
    out: dict[str, float | int] = {}
    for name in ANALOG_SENSORS:
        value = values.get(name)
        if isinstance(value, bool) or not isinstance(value, int | float):
            raise ValueError(f"{name} is not a number")
        if not math.isfinite(value):
            raise ValueError(f"{name} is not finite")
        out[name] = float(value)
    for name in DIGITAL_SENSORS:
        value = values.get(name)
        if isinstance(value, bool) or value not in (0, 1):
            raise ValueError(f"{name} is not 0 or 1")
        out[name] = int(value)
    return out


def build_page(docs: Iterable[Mapping[str, Any]], limit: int) -> Page:
    """Up to `limit` readings from documents sorted by timestamp, copies collapsed.

    Reading stops at the first document of reading `limit + 1`, which only proves that another
    page exists; `next_cursor` is then the last returned reading's timestamp.
    """
    groups: list[list[Mapping[str, Any]]] = []
    more = False
    for doc in docs:
        if groups and _event_id(doc) == _event_id(groups[-1][0]):
            groups[-1].append(doc)
            continue
        if len(groups) == limit:
            more = True
            break
        groups.append([doc])
    items = [item(min(copies, key=_rank)) for copies in groups]
    return Page(items, items[-1]["timestamp"] if more and items else None)


def read_page(
    readings: Collection[dict[str, Any]],
    machine_id: str,
    *,
    order: Order,
    limit: int,
    start: datetime | None = None,
    end: datetime | None = None,
    cursor: datetime | None = None,
) -> Page:
    """One page of a machine's readings; raises `PyMongoError` or `InvalidReadingError`."""
    bounds_: dict[str, datetime] = {}
    if start is not None:
        bounds_["$gte"] = start
    if end is not None:
        bounds_["$lte"] = end
    if cursor is not None:
        bounds_["$lt" if order == "desc" else "$gt"] = cursor
    query: dict[str, Any] = {"meta.machine_id": machine_id}
    if bounds_:
        query["timestamp"] = bounds_
    direction = DESCENDING if order == "desc" else ASCENDING
    found = readings.find(query).sort("timestamp", direction).batch_size(limit + 1)
    try:
        return build_page(found, limit)
    finally:
        found.close()


def bounds(readings: Collection[dict[str, Any]], machine_id: str) -> tuple[str | None, str | None]:
    """The wire timestamps of a machine's oldest and newest stored reading, `None` when none."""
    query = {"meta.machine_id": machine_id}
    edges = []
    for direction in (ASCENDING, DESCENDING):
        doc = readings.find_one(query, {"timestamp": 1}, sort=[("timestamp", direction)])
        edges.append(None if doc is None else _timestamp(doc))
    return edges[0], edges[1]

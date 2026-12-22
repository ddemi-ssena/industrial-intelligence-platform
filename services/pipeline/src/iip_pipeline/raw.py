"""The raw-layer schemas, and the strict conversion of one MongoDB document into one row.

The raw layer is a faithful copy: one row per physical document, duplicates included, because
dbt staging collapses copies on `event_id` with the canonical-copy rule (ADR-0002). A document
that breaks the documented shape (docs/mongodb.md) is not silently coerced: `RawShapeError`
names its `_id` and the field, and the extract task fails.
"""

import math
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Final

import pyarrow as pa
from bson import ObjectId
from iip_core.events import ANALOG_SENSORS, DIGITAL_SENSORS

Row = dict[str, object]

TIMESTAMP: Final = pa.timestamp("ms", tz="UTC")

READINGS_SCHEMA: Final = pa.schema(
    [
        pa.field("_id", pa.string(), nullable=False),
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("timestamp", TIMESTAMP, nullable=False),
        pa.field("machine_id", pa.string(), nullable=False),
        pa.field("source", pa.string(), nullable=False),
        pa.field("token", pa.int64(), nullable=False),
        pa.field("processing_version", pa.string(), nullable=False),
        *(pa.field(name, pa.float64(), nullable=False) for name in ANALOG_SENSORS),
        *(pa.field(name, pa.int8(), nullable=False) for name in DIGITAL_SENSORS),
    ]
)

EVENTS_SCHEMA: Final = pa.schema(
    [
        pa.field("_id", pa.string(), nullable=False),
        pa.field("machine_id", pa.string(), nullable=False),
        pa.field("event_type", pa.string(), nullable=False),
        pa.field("timestamp", TIMESTAMP, nullable=False),
        pa.field("start", TIMESTAMP),
        pa.field("end", TIMESTAMP),
        pa.field("failure_type", pa.string()),
        pa.field("severity", pa.string()),
        pa.field("source_file", pa.string()),
        pa.field("source_row", pa.int64()),
        pa.field("source_nr", pa.string()),
        pa.field("source_failure", pa.string()),
        pa.field("source_severity", pa.string()),
        pa.field("source_report", pa.string()),
    ]
)

READING_FIELDS: Final = frozenset(
    {"_id", "timestamp", "meta", "event_id", "token", "processing_version"}
    | set(ANALOG_SENSORS)
    | set(DIGITAL_SENSORS)
)
META_FIELDS: Final = frozenset({"machine_id", "source"})
FAILURE: Final = "failure"
FAILURE_FIELDS: Final = frozenset(
    {"_id", "machine_id", "event_type", "timestamp", "start", "end", "failure_type", "severity"}
    | {"source"}
)
FAILURE_SOURCE_FIELDS: Final = frozenset(
    {"file", "row", "source_nr", "failure", "severity", "report"}
)


class RawShapeError(ValueError):
    """A stored document does not have the documented shape."""


def _fail(doc: Mapping[str, Any], message: str) -> RawShapeError:
    return RawShapeError(f"document _id={doc.get('_id')!r}: {message}")


def _exact_keys(
    doc: Mapping[str, Any], obj: Mapping[str, Any], want: frozenset[str], where: str
) -> None:
    keys = set(obj)
    missing, extra = sorted(want - keys), sorted(keys - want)
    if missing:
        raise _fail(doc, f"{where}missing field(s) {', '.join(missing)}")
    if extra:
        raise _fail(doc, f"{where}unexpected field(s) {', '.join(extra)}")


def _str(doc: Mapping[str, Any], value: object, name: str) -> str:
    if not isinstance(value, str):
        raise _fail(doc, f"{name} is not a string")
    return value


def _int(doc: Mapping[str, Any], value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise _fail(doc, f"{name} is not an integer")
    return value


def _date(doc: Mapping[str, Any], value: object, name: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise _fail(doc, f"{name} is not a timezone-aware date")
    return value.astimezone(UTC)


def _id(doc: Mapping[str, Any]) -> str:
    value = doc["_id"]
    if isinstance(value, ObjectId):
        return str(value)
    return _str(doc, value, "_id")


def reading_row(doc: Mapping[str, Any]) -> Row:
    """One `sensor_readings` document as a `READINGS_SCHEMA` row."""
    _exact_keys(doc, doc, READING_FIELDS, "")
    meta = doc["meta"]
    if not isinstance(meta, Mapping):
        raise _fail(doc, "meta is not an object")
    _exact_keys(doc, meta, META_FIELDS, "meta: ")
    if not isinstance(doc["_id"], ObjectId):
        raise _fail(doc, "_id is not an ObjectId")
    token = _int(doc, doc["token"], "token")
    if token < 1:
        raise _fail(doc, "token is below 1")
    row: Row = {
        "_id": str(doc["_id"]),
        "event_id": _str(doc, doc["event_id"], "event_id"),
        "timestamp": _date(doc, doc["timestamp"], "timestamp"),
        "machine_id": _str(doc, meta["machine_id"], "meta.machine_id"),
        "source": _str(doc, meta["source"], "meta.source"),
        "token": token,
        "processing_version": _str(doc, doc["processing_version"], "processing_version"),
    }
    for name in ANALOG_SENSORS:
        value = doc[name]
        if not isinstance(value, float) or not math.isfinite(value):
            raise _fail(doc, f"{name} is not a finite double")
        row[name] = value
    for name in DIGITAL_SENSORS:
        value = _int(doc, doc[name], name)
        if value not in (0, 1):
            raise _fail(doc, f"{name} is not 0 or 1")
        row[name] = value
    return row


def event_row(doc: Mapping[str, Any]) -> Row:
    """One `machine_events` document as an `EVENTS_SCHEMA` row. Only failures exist so far."""
    if "_id" not in doc or "event_type" not in doc:
        raise _fail(doc, "missing field(s) _id or event_type")
    event_type = _str(doc, doc["event_type"], "event_type")
    if event_type != FAILURE:
        raise _fail(doc, f"unknown event_type {event_type!r}")
    _exact_keys(doc, doc, FAILURE_FIELDS, "")
    source = doc["source"]
    if not isinstance(source, Mapping):
        raise _fail(doc, "source is not an object")
    _exact_keys(doc, source, FAILURE_SOURCE_FIELDS, "source: ")
    return {
        "_id": _id(doc),
        "machine_id": _str(doc, doc["machine_id"], "machine_id"),
        "event_type": event_type,
        "timestamp": _date(doc, doc["timestamp"], "timestamp"),
        "start": _date(doc, doc["start"], "start"),
        "end": _date(doc, doc["end"], "end"),
        "failure_type": _str(doc, doc["failure_type"], "failure_type"),
        "severity": _str(doc, doc["severity"], "severity"),
        "source_file": _str(doc, source["file"], "source.file"),
        "source_row": _int(doc, source["row"], "source.row"),
        "source_nr": _str(doc, source["source_nr"], "source.source_nr"),
        "source_failure": _str(doc, source["failure"], "source.failure"),
        "source_severity": _str(doc, source["severity"], "source.severity"),
        "source_report": _str(doc, source["report"], "source.report"),
    }

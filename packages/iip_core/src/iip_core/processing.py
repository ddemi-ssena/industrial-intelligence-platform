"""Processor-stage logic: range checks, cleaning, the processed wire form and DLQ records.

Pure functions only; the processor service owns Kafka and MongoDB. Nothing here raises on
bad input: every outcome is either a processed message or a list of issue codes.
"""

import base64
import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final

from iip_core.events import (
    ANALOG_SENSORS,
    DIGITAL_SENSORS,
    SENSOR_NAMES,
    SensorEvent,
    ValidationIssue,
    ValidationResult,
    event_id,
    is_encodable,
    is_event_id,
    machine_id_issue,
    parse_source_timestamp,
    parse_wire_timestamp,
    validate_event,
    wire_timestamp,
)

PROCESSING_VERSION: Final = "1"

# Physically impossible values only, inclusive. The pinned data spans -0.036..10.68 bar,
# 15.4..89.05 °C and 0.02..9.295 A, so no real reading is rejected (data-quality report).
_PRESSURE: Final = (-1.0, 20.0)
ANALOG_BOUNDS: Final[Mapping[str, tuple[float, float]]] = {
    "TP2": _PRESSURE,
    "TP3": _PRESSURE,
    "H1": _PRESSURE,
    "DV_pressure": _PRESSURE,
    "Reservoirs": _PRESSURE,
    "Oil_temperature": (-40.0, 150.0),
    "Motor_current": (-1.0, 50.0),
}

# Bounds on what a processor DLQ record embeds from the rejected message, so the record and its key
# stay below Kafka's 1,000,000-byte client limit even when every character needs JSON escaping.
MAX_ORIGINAL_BYTES: Final = 65_536
MAX_KEY_BYTES: Final = 1_024
MAX_ISSUES: Final = 100
MAX_FIELD_LENGTH: Final = 200

# How many levels deep a DLQ record may nest and still be stored as a document.
MAX_RECORD_DEPTH: Final = 50
_INT64: Final = 2**63

STAGE_PRODUCER: Final = "producer"
STAGE_PROCESSOR: Final = "processor"
STAGE_UNKNOWN: Final = "unknown"
UNPARSEABLE_REASON: Final = "unparseable_dlq_record"


@dataclass(frozen=True)
class RawOutcome:
    """Exactly one of `processed` and `issues` is populated. The context fields hold what
    could be parsed from a rejected message, each only when it is well-formed."""

    processed: bytes | None
    issues: tuple[ValidationIssue, ...]
    event_id: str | None = None
    machine_id: str | None = None
    timestamp: datetime | None = None
    event: SensorEvent | None = None  # the validated event, for processed outcomes only


@dataclass(frozen=True)
class DqEntry:
    """One `data_quality_logs` entry derived from one DLQ record value."""

    id: str
    stage: str
    reason: str
    issues: tuple[ValidationIssue, ...]
    event_id: str | None
    machine_id: str | None
    timestamp: datetime | None
    record: dict[str, object] | None
    record_text: str | None


def _dumps(value: object) -> bytes:
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()


def encode_processed(event: SensorEvent) -> bytes:
    """The cleaned event: analog values unchanged, digital values as integers 0/1."""
    data: dict[str, object] = {name: event.sensor_data[name] for name in ANALOG_SENSORS}
    data.update({name: int(event.sensor_data[name]) for name in DIGITAL_SENSORS})
    return _dumps(
        {
            "event_id": event.event_id,
            "machine_id": event.machine_id,
            "timestamp": wire_timestamp(event.timestamp),
            "sensor_data": {name: data[name] for name in SENSOR_NAMES},
            "source": event.source,
            "event_type": event.event_type,
            "processing_version": PROCESSING_VERSION,
        }
    )


def decode_processed(raw: bytes | None) -> ValidationResult:
    """Parse and validate one `sensor.processed` value: the event contract plus a
    `processing_version` string. Never raises on malformed input."""
    if raw is None:
        return ValidationResult(None, (ValidationIssue("", "missing_value"),))
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (ValueError, RecursionError):
        return ValidationResult(None, (ValidationIssue("", "invalid_json"),))
    if not isinstance(payload, dict):
        return ValidationResult(None, (ValidationIssue("", "not_an_object"),))
    version = payload.pop("processing_version", None)
    result = validate_event(payload)
    issues = list(result.issues)
    if version is None:
        issues.append(ValidationIssue("processing_version", "missing_field"))
    elif not isinstance(version, str):
        issues.append(ValidationIssue("processing_version", "wrong_type"))
    if issues:
        return ValidationResult(None, tuple(issues))
    return result


def reading_document(event: SensorEvent, token: int) -> dict[str, object]:
    """The `sensor_readings` document for one validated event (docs/mongodb.md).

    MongoDB cannot validate time series documents, so this builder is the enforcement point:
    exactly these fields, analogs as floats, digitals as integers 0/1. `_id` is left to MongoDB.
    """
    if isinstance(token, bool) or not isinstance(token, int) or token < 1:
        raise ValueError(f"token must be an int of at least 1, got {token!r}")
    doc: dict[str, object] = {
        "timestamp": event.timestamp,
        "meta": {"machine_id": event.machine_id, "source": event.source},
        "event_id": event.event_id,
        "token": token,
        "processing_version": PROCESSING_VERSION,
    }
    doc.update({name: float(event.sensor_data[name]) for name in ANALOG_SENSORS})
    doc.update({name: int(event.sensor_data[name]) for name in DIGITAL_SENSORS})
    return doc


_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)


def _utc_ms(ts: datetime) -> int:
    if ts.utcoffset() != timedelta(0):
        raise ValueError(f"timestamp must be timezone-aware UTC, got {ts!r}")
    return (ts - _EPOCH) // timedelta(milliseconds=1)


def live_fields(event: SensorEvent) -> dict[str, str]:
    """The Redis `latest_reading` hash for one event (docs/redis.md): every value a string,
    analogs as `repr(float)` and digitals as `0`/`1`, plus `ts_ms` for the newer-only check."""
    return _hash_fields(event.event_id, event.timestamp, PROCESSING_VERSION, event.sensor_data)


def live_fields_from_reading(doc: Mapping[str, Any]) -> dict[str, str]:
    """The same hash built from a stored `sensor_readings` document, for the Redis rebuild and
    drift check. It keeps the `processing_version` that was stored."""
    return _hash_fields(doc["event_id"], doc["timestamp"], doc["processing_version"], doc)


def _hash_fields(
    ident: str, timestamp: datetime, version: str, sensors: Mapping[str, Any]
) -> dict[str, str]:
    fields = {
        "event_id": ident,
        "timestamp": wire_timestamp(timestamp),
        "ts_ms": str(_utc_ms(timestamp)),
        "processing_version": version,
    }
    fields.update({name: repr(float(sensors[name])) for name in ANALOG_SENSORS})
    fields.update({name: str(int(sensors[name])) for name in DIGITAL_SENSORS})
    return fields


def live_delta(event: SensorEvent) -> str:
    """The `live:events` JSON object without `total_events` and `newer`, which the Redis
    script prepends (Lua's cjson would round the floats, so the JSON is built here)."""
    _utc_ms(event.timestamp)
    sensors: dict[str, object] = {name: float(event.sensor_data[name]) for name in ANALOG_SENSORS}
    sensors.update({name: int(event.sensor_data[name]) for name in DIGITAL_SENSORS})
    return _dumps(
        {
            "event_id": event.event_id,
            "machine_id": event.machine_id,
            "timestamp": wire_timestamp(event.timestamp),
            "sensors": {name: sensors[name] for name in SENSOR_NAMES},
        }
    ).decode()


def range_issues(event: SensorEvent) -> list[ValidationIssue]:
    issues = []
    for name, (low, high) in ANALOG_BOUNDS.items():
        if not low <= event.sensor_data[name] <= high:
            issues.append(ValidationIssue(f"sensor_data.{name}", "out_of_range"))
    return issues


def _text(payload: object, field: str) -> str | None:
    value = payload.get(field) if isinstance(payload, dict) else None
    return value if isinstance(value, str) else None


def process_raw(key: bytes | None, value: bytes | None) -> RawOutcome:
    """Validate, range-check and clean one `sensor.raw` message. Never raises."""
    try:
        payload: object = json.loads((value or b"").decode("utf-8"))
    except (ValueError, RecursionError):
        return RawOutcome(None, (ValidationIssue("", "invalid_json"),))

    ident = _text(payload, "event_id")
    machine = _text(payload, "machine_id")
    ts_text = _text(payload, "timestamp")
    context_id = ident if ident is not None and is_event_id(ident) else None
    context_machine = machine if machine is not None and machine_id_issue(machine) is None else None
    context_ts = parse_wire_timestamp(ts_text) if ts_text is not None else None

    result = validate_event(payload)
    issues = list(result.issues)
    if result.event is not None:
        issues += range_issues(result.event)
    if context_machine is not None:
        try:
            key_text = None if key is None else key.decode("utf-8")
        except UnicodeDecodeError:
            key_text = None
        if key_text != context_machine:
            issues.append(ValidationIssue("key", "key_mismatch"))

    if result.event is not None and not issues:
        return RawOutcome(
            encode_processed(result.event),
            (),
            result.event.event_id,
            result.event.machine_id,
            result.event.timestamp,
            result.event,
        )
    return RawOutcome(None, tuple(issues), context_id, context_machine, context_ts)


def dlq_key(outcome: RawOutcome, key: bytes | None) -> bytes | None:
    """The DLQ message key: the parsed machine, else the original key unless it is too long."""
    if outcome.machine_id is not None:
        return outcome.machine_id.encode()
    return key if key is not None and len(key) <= MAX_KEY_BYTES else None


def _field_name(name: str) -> str:
    """A bounded field path. Lone surrogates become `?`, so the record can be stored."""
    return name[:MAX_FIELD_LENGTH].encode("utf-8", "replace").decode("utf-8")


def processor_dlq_record(
    outcome: RawOutcome,
    topic: str,
    partition: int,
    offset: int,
    key: bytes | None,
    value: bytes | None,
) -> bytes:
    """The processor-stage DLQ value. No wall-clock fields: the same message always
    produces the same bytes. A value longer than `MAX_ORIGINAL_BYTES` is embedded truncated,
    with `original_truncated` and its full `original_size`; a cut issue list adds `issues_total`
    and a cut key adds `key_size`."""
    raw = value or b""
    record: dict[str, object] = {
        "stage": STAGE_PROCESSOR,
        "issues": [
            {"field": _field_name(i.field), "code": i.code} for i in outcome.issues[:MAX_ISSUES]
        ],
    }
    if len(outcome.issues) > MAX_ISSUES:
        record["issues_total"] = len(outcome.issues)
    record |= {
        "event_id": outcome.event_id,
        "machine_id": outcome.machine_id,
        "timestamp": None if outcome.timestamp is None else wire_timestamp(outcome.timestamp),
        "source_topic": topic,
        "source_partition": partition,
        "source_offset": offset,
        "key": _utf8(key),
    }
    if key is not None and len(key) > MAX_KEY_BYTES:
        if record["key"] is not None:
            record["key"] = key[:MAX_KEY_BYTES].decode("utf-8", "ignore")
        record["key_size"] = len(key)
    # Text or base64 is decided on the full value; only the embedded copy is bounded.
    kept = raw[:MAX_ORIGINAL_BYTES]
    if _utf8(raw) is not None:
        # A prefix of valid UTF-8 can only break inside its last character: drop that part.
        record["original_text"] = kept.decode("utf-8", "ignore")
    else:
        record["original_base64"] = base64.b64encode(kept).decode("ascii")
    if len(raw) > MAX_ORIGINAL_BYTES:
        record["original_truncated"] = True
        record["original_size"] = len(raw)
    return _dumps(record)


def _utf8(raw: bytes | None) -> str | None:
    if raw is None:
        return None
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return None


def _storable(value: object, depth: int = 1) -> bool:
    """Whether MongoDB can store a decoded JSON value: safe field names (no `$` prefix, `.` or
    NUL), encodable text, 64-bit integers and at most `MAX_RECORD_DEPTH` levels."""
    if isinstance(value, str):
        return is_encodable(value)
    if isinstance(value, int):
        return -_INT64 <= value < _INT64
    if isinstance(value, dict):
        return depth <= MAX_RECORD_DEPTH and all(
            _storable_name(k) and _storable(v, depth + 1) for k, v in value.items()
        )
    if isinstance(value, list):
        return depth <= MAX_RECORD_DEPTH and all(_storable(v, depth + 1) for v in value)
    return True


def _storable_name(name: str) -> bool:
    return not name.startswith("$") and "." not in name and "\0" not in name and is_encodable(name)


def _issues(value: object) -> tuple[ValidationIssue, ...] | None:
    if not isinstance(value, list):
        return None
    issues = []
    for item in value:
        if not (
            isinstance(item, dict)
            and set(item) == {"field", "code"}
            and isinstance(item["field"], str)
            and isinstance(item["code"], str)
        ):
            return None
        issues.append(ValidationIssue(item["field"], item["code"]))
    return tuple(issues)


def dq_entry(value: bytes | None) -> DqEntry:
    """Turn any `sensor.dlq` value into a data-quality entry. Never raises.

    Records that are not a well-formed producer- or processor-stage record become stage
    `unknown`, kept as text.
    """
    raw = value or b""
    entry_id = "dq-" + hashlib.sha256(raw).hexdigest()[:32]
    unknown = DqEntry(
        entry_id,
        STAGE_UNKNOWN,
        UNPARSEABLE_REASON,
        (),
        None,
        None,
        None,
        None,
        raw.decode("utf-8", "replace"),
    )
    try:
        payload: object = json.loads(raw.decode("utf-8"))
        storable = _storable(payload)
    except (ValueError, RecursionError):
        return unknown
    if not isinstance(payload, dict) or not storable:
        return unknown
    stage = payload.get("stage")
    issues = _issues(payload.get("issues"))
    if stage not in (STAGE_PRODUCER, STAGE_PROCESSOR) or issues is None:
        return unknown

    machine = _text(payload, "machine_id")
    machine = machine if machine is not None and machine.strip() else None
    ident: str | None = None
    ts: datetime | None = None
    if stage == STAGE_PRODUCER:
        literal = _text(payload, "source_timestamp")
        ts = parse_source_timestamp(literal) if literal is not None else None
        if machine is not None and ts is not None and literal is not None:
            ident = event_id(machine, literal)
    else:
        candidate = _text(payload, "event_id")
        ident = candidate if candidate is not None and is_event_id(candidate) else None
        ts_text = _text(payload, "timestamp")
        ts = parse_wire_timestamp(ts_text) if ts_text is not None else None

    return DqEntry(
        entry_id,
        str(stage),
        ",".join(i.code for i in issues),
        issues,
        ident,
        machine,
        ts,
        payload,
        None,
    )

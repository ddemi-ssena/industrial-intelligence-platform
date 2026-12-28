"""The `SensorEvent` contract: deterministic identity, JSON wire form and validation (ADR-0004).

Pure functions only. The producer builds events with `build_event` and `encode_event`; the
processor reads them with `decode_event`, which never raises on bad input and reports
stable issue codes instead.
"""

import hashlib
import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Final

DATASET: Final = "metropt3"
SOURCE: Final = "metropt3"
EVENT_TYPE: Final = "SENSOR_READING"
DEFAULT_MACHINE_ID: Final = "METROPT_COMPRESSOR_01"
# The ID is the Kafka key and is repeated in every output, so its length bounds message sizes.
MAX_MACHINE_ID_LENGTH: Final = 128

ANALOG_SENSORS: Final = (
    "TP2",
    "TP3",
    "H1",
    "DV_pressure",
    "Reservoirs",
    "Oil_temperature",
    "Motor_current",
)
DIGITAL_SENSORS: Final = (
    "COMP",
    "DV_eletric",
    "Towers",
    "MPG",
    "LPS",
    "Pressure_switch",
    "Oil_level",
    "Caudal_impulses",
)
SENSOR_NAMES: Final = ANALOG_SENSORS + DIGITAL_SENSORS

FIELDS: Final = ("event_id", "machine_id", "timestamp", "sensor_data", "source", "event_type")

_EVENT_ID = re.compile(r"mp3-[0-9a-f]{32}")
_SOURCE_TS = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}")
_WIRE_TS = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z")
_SOURCE_FORMAT = "%Y-%m-%d %H:%M:%S"
_WIRE_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


@dataclass(frozen=True)
class SensorEvent:
    event_id: str
    machine_id: str
    timestamp: datetime
    sensor_data: Mapping[str, float]
    source: str = SOURCE
    event_type: str = EVENT_TYPE


@dataclass(frozen=True)
class ValidationIssue:
    field: str
    code: str


@dataclass(frozen=True)
class ValidationResult:
    """Exactly one of `event` and `issues` is populated."""

    event: SensorEvent | None
    issues: tuple[ValidationIssue, ...]


def _parse(text: str, pattern: re.Pattern[str], fmt: str) -> datetime | None:
    if not pattern.fullmatch(text):
        return None
    try:
        return datetime.strptime(text, fmt).replace(tzinfo=UTC)
    except ValueError:
        return None


def _fmt(ts: datetime, separator: str, suffix: str) -> str:
    return (
        f"{ts.year:04d}-{ts.month:02d}-{ts.day:02d}{separator}"
        f"{ts.hour:02d}:{ts.minute:02d}:{ts.second:02d}{suffix}"
    )


def parse_source_timestamp(text: str) -> datetime | None:
    """A UTC datetime for a canonical `YYYY-MM-DD HH:MM:SS` literal, else `None`."""
    return _parse(text, _SOURCE_TS, _SOURCE_FORMAT)


def parse_wire_timestamp(text: str) -> datetime | None:
    """A UTC datetime for a canonical `YYYY-MM-DDTHH:MM:SSZ` string, else `None`."""
    return _parse(text, _WIRE_TS, _WIRE_FORMAT)


def is_event_id(text: str) -> bool:
    """Whether `text` is well-formed: `mp3-` + 32 lowercase hex characters."""
    return _EVENT_ID.fullmatch(text) is not None


def is_encodable(text: str) -> bool:
    """Whether `text` can be written as UTF-8. JSON escapes such as `\\ud800` can decode to a
    lone surrogate, which cannot."""
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def machine_id_issue(machine_id: str) -> str | None:
    """The issue code of an unusable machine ID, or `None` when it is usable."""
    if not machine_id.strip():
        return "empty_machine_id"
    if len(machine_id) > MAX_MACHINE_ID_LENGTH or not is_encodable(machine_id):
        return "invalid_machine_id"
    return None


def source_literal(ts: datetime) -> str:
    """The source CSV form of a timestamp, `YYYY-MM-DD HH:MM:SS`."""
    return _fmt(ts, " ", "")


def wire_timestamp(ts: datetime) -> str:
    """The event's wire form of a timestamp, `YYYY-MM-DDTHH:MM:SSZ`."""
    return _fmt(ts, "T", "Z")


def event_id(machine_id: str, source_timestamp: str) -> str:
    """`mp3-` + the first 32 hex chars of SHA-256 over `dataset|machine|literal timestamp`.

    The literal must already be in the source form; it is not trimmed or normalized.
    """
    if not machine_id.strip():
        raise ValueError("machine_id must not be blank")
    if _parse(source_timestamp, _SOURCE_TS, _SOURCE_FORMAT) is None:
        raise ValueError(f"source timestamp is not YYYY-MM-DD HH:MM:SS: {source_timestamp!r}")
    key = f"{DATASET}|{machine_id}|{source_timestamp}".encode()
    return "mp3-" + hashlib.sha256(key).hexdigest()[:32]


def to_wire(event: SensorEvent) -> dict[str, object]:
    return {
        "event_id": event.event_id,
        "machine_id": event.machine_id,
        "timestamp": wire_timestamp(event.timestamp),
        "sensor_data": {name: event.sensor_data[name] for name in SENSOR_NAMES},
        "source": event.source,
        "event_type": event.event_type,
    }


def encode_event(event: SensorEvent) -> bytes:
    """Compact UTF-8 JSON; the same event always encodes to the same bytes."""
    return json.dumps(to_wire(event), separators=(",", ":"), allow_nan=False).encode()


def row_to_event(
    source_timestamp: str,
    values: Mapping[str, object],
    machine_id: str = DEFAULT_MACHINE_ID,
) -> ValidationResult:
    """Convert one source row into an event, or every issue that prevents it. Never raises.

    A non-canonical source literal is reported as `timestamp: invalid_timestamp` and an unusable
    machine with its `machine_id_issue` code; sensor issues are reported alongside them.
    """
    ts = _parse(source_timestamp, _SOURCE_TS, _SOURCE_FORMAT)
    machine_issue = machine_id_issue(machine_id)
    if ts is not None and machine_issue is None:
        return validate_event(
            {
                "event_id": event_id(machine_id, source_timestamp),
                "machine_id": machine_id,
                "timestamp": wire_timestamp(ts),
                "sensor_data": dict(values),
                "source": SOURCE,
                "event_type": EVENT_TYPE,
            }
        )
    issues: list[ValidationIssue] = []
    if machine_issue is not None:
        issues.append(ValidationIssue("machine_id", machine_issue))
    if ts is None:
        issues.append(ValidationIssue("timestamp", "invalid_timestamp"))
    sensor_issues, _ = _check_sensors(values)
    return ValidationResult(None, (*issues, *sensor_issues))


def build_event(
    source_timestamp: str,
    values: Mapping[str, object],
    machine_id: str = DEFAULT_MACHINE_ID,
) -> SensorEvent:
    """Build a validated event from one source row; raises `ValueError` on invalid input."""
    if _parse(source_timestamp, _SOURCE_TS, _SOURCE_FORMAT) is None:
        raise ValueError(f"source timestamp is not YYYY-MM-DD HH:MM:SS: {source_timestamp!r}")
    if not machine_id.strip():
        raise ValueError("machine_id must not be blank")
    result = row_to_event(source_timestamp, values, machine_id)
    if result.event is None:
        codes = ", ".join(f"{i.field}:{i.code}" for i in result.issues)
        raise ValueError(f"invalid event: {codes}")
    return result.event


def decode_event(raw: bytes) -> ValidationResult:
    """Parse and validate one wire message. Never raises on malformed input."""
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (ValueError, RecursionError):  # also bad UTF-8 and integers with too many digits
        return ValidationResult(None, (ValidationIssue("", "invalid_json"),))
    return validate_event(payload)


def _is_number(value: object) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def _check_sensors(data: Mapping[str, object]) -> tuple[list[ValidationIssue], dict[str, float]]:
    issues: list[ValidationIssue] = []
    values: dict[str, float] = {}
    for name in SENSOR_NAMES:
        field = f"sensor_data.{name}"
        value = data.get(name)
        if value is None:
            issues.append(ValidationIssue(field, "missing_sensor"))
        elif not _is_number(value):
            issues.append(ValidationIssue(field, "wrong_type"))
        else:
            try:
                number = float(value)  # type: ignore[arg-type]
            except OverflowError:  # an integer beyond the float range
                number = math.inf
            if not math.isfinite(number):
                issues.append(ValidationIssue(field, "non_finite_value"))
            elif name in DIGITAL_SENSORS and number not in (0.0, 1.0):
                issues.append(ValidationIssue(field, "invalid_digital_value"))
            else:
                values[name] = number
    extra = sorted(str(k) for k in data if k not in SENSOR_NAMES)
    issues += [ValidationIssue(f"sensor_data.{name}", "unexpected_sensor") for name in extra]
    return issues, values


def validate_event(payload: object) -> ValidationResult:
    """Check a decoded payload against the contract and collect every issue.

    Issues are ordered by top-level field in wire order (sensors in `SENSOR_NAMES` order,
    then unexpected sensors sorted), followed by unexpected top-level fields sorted.
    Issues carry field paths and codes only, never raw values.
    """
    if not isinstance(payload, dict):
        return ValidationResult(None, (ValidationIssue("", "not_an_object"),))

    by_field: dict[str, list[ValidationIssue]] = {f: [] for f in FIELDS}

    def flag(field: str, code: str) -> None:
        by_field[field].append(ValidationIssue(field, code))

    for field in FIELDS:
        if field not in payload:
            flag(field, "missing_field")
        elif field != "sensor_data" and not isinstance(payload[field], str):
            flag(field, "wrong_type")

    def text(field: str) -> str | None:
        value = payload.get(field)
        return value if isinstance(value, str) else None

    ident, machine, ts_text = text("event_id"), text("machine_id"), text("timestamp")
    if ident is not None and not _EVENT_ID.fullmatch(ident):
        flag("event_id", "invalid_event_id")
    machine_issue = machine_id_issue(machine) if machine is not None else None
    if machine_issue is not None:
        flag("machine_id", machine_issue)
    ts = _parse(ts_text, _WIRE_TS, _WIRE_FORMAT) if ts_text is not None else None
    if ts_text is not None and ts is None:
        flag("timestamp", "invalid_timestamp")
    source, event_type = text("source"), text("event_type")
    if source is not None and source != SOURCE:
        flag("source", "invalid_source")
    if event_type is not None and event_type != EVENT_TYPE:
        flag("event_type", "invalid_event_type")

    values: dict[str, float] = {}
    if "sensor_data" in payload:
        data = payload["sensor_data"]
        if isinstance(data, dict):
            sensor_issues, values = _check_sensors(data)
            by_field["sensor_data"] += sensor_issues
        else:
            flag("sensor_data", "wrong_type")

    if (
        ident is not None
        and machine is not None
        and ts is not None
        and not by_field["event_id"]
        and not by_field["machine_id"]
        and ident != event_id(machine, source_literal(ts))
    ):
        flag("event_id", "event_id_mismatch")

    issues = [issue for field in FIELDS for issue in by_field[field]]
    extra = sorted(str(k) for k in payload if k not in FIELDS)
    issues += [ValidationIssue(name, "unexpected_field") for name in extra]
    if issues:
        return ValidationResult(None, tuple(issues))
    assert ident is not None and machine is not None and ts is not None
    return ValidationResult(SensorEvent(ident, machine, ts, values), ())

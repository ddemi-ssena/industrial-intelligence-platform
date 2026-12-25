"""Anomaly records: the `machine_events` document and the `sensor.anomalies` message
(docs/mongodb.md, docs/event-schema.md). Pure functions only; the scorer owns I/O.

One anomaly per reading: its identity is `anomaly:<event_id>`, so a repeated write of the same
reading is a duplicate key, never a second record. Neither shape carries a wall-clock time, so
writing the same anomaly again produces the same bytes.
"""

import json
import math
from typing import Final

from iip_core.events import ANALOG_SENSORS, DIGITAL_SENSORS, SensorEvent, wire_timestamp

ANOMALY: Final = "anomaly"


def anomaly_id(event_id: str) -> str:
    return f"{ANOMALY}:{event_id}"


def _sensor_data(event: SensorEvent) -> dict[str, float | int]:
    data: dict[str, float | int] = {name: float(event.sensor_data[name]) for name in ANALOG_SENSORS}
    data.update({name: int(event.sensor_data[name]) for name in DIGITAL_SENSORS})
    return data


def _check(score: float, model_name: str, model_version: str) -> float:
    value = float(score)
    if not math.isfinite(value):
        raise ValueError(f"score must be finite, got {score!r}")
    if not model_name.strip() or not model_version.strip():
        raise ValueError("model_name and model_version must not be blank")
    return value


def anomaly_document(
    event: SensorEvent, score: float, model_name: str, model_version: str
) -> dict[str, object]:
    """The `machine_events` record of one flagged reading; `ValueError` for a non-finite score
    or a blank model name or version."""
    value = _check(score, model_name, model_version)
    return {
        "_id": anomaly_id(event.event_id),
        "machine_id": event.machine_id,
        "event_type": ANOMALY,
        "timestamp": event.timestamp,
        "event_id": event.event_id,
        "score": value,
        "model_name": model_name,
        "model_version": model_version,
        "sensor_data": _sensor_data(event),
    }


def anomaly_message(event: SensorEvent, score: float, model_name: str, model_version: str) -> bytes:
    """The `sensor.anomalies` value: compact UTF-8 JSON, the same bytes for the same anomaly."""
    value = _check(score, model_name, model_version)
    payload = {
        "anomaly_id": anomaly_id(event.event_id),
        "event_id": event.event_id,
        "machine_id": event.machine_id,
        "timestamp": wire_timestamp(event.timestamp),
        "score": value,
        "model_name": model_name,
        "model_version": model_version,
        "sensor_data": _sensor_data(event),
    }
    return json.dumps(payload, separators=(",", ":"), allow_nan=False).encode()

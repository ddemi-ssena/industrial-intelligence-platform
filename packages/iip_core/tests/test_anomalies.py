"""Anomaly record builders and the `sensor.processed` decoder."""

import json
import math
from datetime import UTC, datetime

import pytest
from iip_core import events as ev
from iip_core.anomalies import anomaly_document, anomaly_id, anomaly_message
from iip_core.processing import decode_processed, encode_processed


def _event() -> ev.SensorEvent:
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 1.5)
    values["Oil_temperature"] = 53.60000000000001
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1))
    values["COMP"] = 0
    return ev.build_event("2020-04-18 00:00:01", values)


E = _event()
SENSORS: dict[str, object] = {name: 1.5 for name in ev.ANALOG_SENSORS}
SENSORS["Oil_temperature"] = 53.60000000000001
SENSORS.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1))
SENSORS["COMP"] = 0


def test_the_id_is_the_event_id_with_a_prefix() -> None:
    assert anomaly_id(E.event_id) == f"anomaly:{E.event_id}"


def test_the_document_has_exactly_the_documented_fields() -> None:
    doc = anomaly_document(E, 0.75, "iip_anomaly_detector", "1")
    assert doc == {
        "_id": f"anomaly:{E.event_id}",
        "machine_id": ev.DEFAULT_MACHINE_ID,
        "event_type": "anomaly",
        "timestamp": datetime(2020, 4, 18, 0, 0, 1, tzinfo=UTC),
        "event_id": E.event_id,
        "score": 0.75,
        "model_name": "iip_anomaly_detector",
        "model_version": "1",
        "sensor_data": SENSORS,
    }
    data = doc["sensor_data"]
    assert isinstance(data, dict)
    assert all(type(data[n]) is float for n in ev.ANALOG_SENSORS)
    assert all(type(data[n]) is int for n in ev.DIGITAL_SENSORS)


def test_the_message_is_compact_json_with_the_wire_timestamp() -> None:
    raw = anomaly_message(E, 0.75, "iip_anomaly_detector", "1")
    assert json.loads(raw) == {
        "anomaly_id": f"anomaly:{E.event_id}",
        "event_id": E.event_id,
        "machine_id": ev.DEFAULT_MACHINE_ID,
        "timestamp": "2020-04-18T00:00:01Z",
        "score": 0.75,
        "model_name": "iip_anomaly_detector",
        "model_version": "1",
        "sensor_data": SENSORS,
    }
    assert b" " not in raw
    assert anomaly_message(E, 0.75, "iip_anomaly_detector", "1") == raw


@pytest.mark.parametrize("score", [math.nan, math.inf, -math.inf])
def test_a_non_finite_score_is_rejected(score: float) -> None:
    with pytest.raises(ValueError, match="finite"):
        anomaly_document(E, score, "m", "1")
    with pytest.raises(ValueError, match="finite"):
        anomaly_message(E, score, "m", "1")


@pytest.mark.parametrize(("name", "version"), [("", "1"), ("m", " ")])
def test_a_blank_model_is_rejected(name: str, version: str) -> None:
    with pytest.raises(ValueError, match="blank"):
        anomaly_document(E, 1.0, name, version)


def test_a_processed_message_decodes_to_its_event() -> None:
    result = decode_processed(encode_processed(E))
    assert result.issues == ()
    assert result.event == E


@pytest.mark.parametrize(
    ("raw", "code"),
    [
        (None, "missing_value"),
        (b"\xff", "invalid_json"),
        (b"1" * 5_000, "invalid_json"),
        (b"[]", "not_an_object"),
    ],
)
def test_a_malformed_processed_message_is_an_issue(raw: bytes | None, code: str) -> None:
    result = decode_processed(raw)
    assert result.event is None
    assert [i.code for i in result.issues] == [code]


def test_a_processed_message_needs_its_version() -> None:
    payload = json.loads(encode_processed(E))
    del payload["processing_version"]
    result = decode_processed(json.dumps(payload).encode())
    assert [(i.field, i.code) for i in result.issues] == [("processing_version", "missing_field")]
    payload["processing_version"] = 1
    result = decode_processed(json.dumps(payload).encode())
    assert [(i.field, i.code) for i in result.issues] == [("processing_version", "wrong_type")]


def test_unusable_values_in_a_processed_message_are_issues() -> None:
    payload = json.loads(encode_processed(E))
    payload["machine_id"] = "\ud800"
    payload["sensor_data"]["TP2"] = 10**400
    result = decode_processed(json.dumps(payload).encode())
    assert [(i.field, i.code) for i in result.issues] == [
        ("machine_id", "invalid_machine_id"),
        ("sensor_data.TP2", "non_finite_value"),
    ]


def test_a_raw_event_issue_is_reported() -> None:
    payload = json.loads(encode_processed(E))
    payload["sensor_data"]["TP2"] = "x"
    result = decode_processed(json.dumps(payload).encode())
    assert [(i.field, i.code) for i in result.issues] == [("sensor_data.TP2", "wrong_type")]

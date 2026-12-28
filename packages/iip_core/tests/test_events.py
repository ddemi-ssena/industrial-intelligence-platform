import hashlib
import json
import random
from datetime import UTC, datetime
from typing import Any

import pytest
from iip_core import events as ev

FIRST_ROW = "2020-02-01 00:00:00"
LAST_ROW = "2020-09-01 03:59:50"
GOLDEN = {
    FIRST_ROW: "mp3-81c3a74e278a3c000a0e70a7bb43b35d",
    LAST_ROW: "mp3-7bccb297a0d41f25c9f3b062e084c7bb",
}


def _values(**overrides: object) -> dict[str, object]:
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 1.5)
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 0.0))
    values.update(overrides)
    return values


def _payload(**overrides: object) -> dict[str, Any]:
    payload = ev.to_wire(ev.build_event(FIRST_ROW, _values()))
    payload.update(overrides)
    return payload


def _codes(payload: object) -> list[tuple[str, str]]:
    result = ev.validate_event(payload)
    assert result.event is None
    return [(i.field, i.code) for i in result.issues]


# ------------------------------------------------------------------ identity


def test_event_id_matches_the_documented_formula() -> None:
    expected = hashlib.sha256(b"metropt3|M1|2020-03-29 01:00:00").hexdigest()[:32]
    assert ev.event_id("M1", "2020-03-29 01:00:00") == "mp3-" + expected


@pytest.mark.parametrize(("literal", "golden"), sorted(GOLDEN.items()))
def test_golden_ids(literal: str, golden: str) -> None:
    assert ev.event_id(ev.DEFAULT_MACHINE_ID, literal) == golden


def test_ids_do_not_depend_on_row_order_or_subset() -> None:
    rows = [f"2020-02-01 00:{m:02d}:{s:02d}" for m in range(3) for s in range(0, 60, 10)]
    full = {r: ev.event_id(ev.DEFAULT_MACHINE_ID, r) for r in rows}
    shuffled = rows[:]
    random.Random(7).shuffle(shuffled)
    assert {r: ev.event_id(ev.DEFAULT_MACHINE_ID, r) for r in shuffled} == full
    subset = shuffled[::3]
    assert all(ev.event_id(ev.DEFAULT_MACHINE_ID, r) == full[r] for r in subset)
    assert len(set(full.values())) == len(rows)


@pytest.mark.parametrize(
    "literal",
    [
        "2020-02-01T00:00:00",
        " 2020-02-01 00:00:00",
        "2020-02-01 00:00:00.0",
        "2020-2-1 00:00:00",
        "2020-02-30 00:00:00",
        "\uff12\uff10\uff12\uff10-02-01 00:00:00",
    ],
)
def test_event_id_rejects_non_canonical_literals(literal: str) -> None:
    with pytest.raises(ValueError, match="source timestamp"):
        ev.event_id(ev.DEFAULT_MACHINE_ID, literal)


def test_event_id_rejects_blank_machine() -> None:
    with pytest.raises(ValueError, match="machine_id"):
        ev.event_id("  ", FIRST_ROW)


# ---------------------------------------------------------- build and encode


def test_build_encode_decode_round_trip() -> None:
    event = ev.build_event(LAST_ROW, _values(TP2=-0.012, COMP=1, Motor_current=4))

    assert event.event_id == GOLDEN[LAST_ROW]
    assert event.timestamp == datetime(2020, 9, 1, 3, 59, 50, tzinfo=UTC)
    raw = ev.encode_event(event)
    wire = json.loads(raw)
    assert list(wire) == list(ev.FIELDS)
    assert wire["timestamp"] == "2020-09-01T03:59:50Z"
    assert list(wire["sensor_data"]) == list(ev.SENSOR_NAMES)
    assert wire["sensor_data"]["COMP"] == 1.0 and wire["sensor_data"]["Motor_current"] == 4.0

    decoded = ev.decode_event(raw)
    assert decoded.issues == ()
    assert decoded.event == event


def test_encoding_is_byte_stable() -> None:
    a = ev.build_event(FIRST_ROW, _values())
    b = ev.build_event(FIRST_ROW, dict(reversed(list(_values().items()))))
    assert ev.encode_event(a) == ev.encode_event(b)
    assert b" " not in ev.encode_event(a)


def test_build_event_raises_with_codes() -> None:
    with pytest.raises(ValueError, match=r"sensor_data\.LPS:invalid_digital_value"):
        ev.build_event(FIRST_ROW, _values(LPS=0.5))
    with pytest.raises(ValueError, match="source timestamp"):
        ev.build_event("2020-02-01", _values())


def test_source_and_wire_timestamps_map_one_to_one() -> None:
    ts = datetime(2020, 3, 29, 1, 0, 0, tzinfo=UTC)
    assert ev.source_literal(ts) == "2020-03-29 01:00:00"
    assert ev.wire_timestamp(ts) == "2020-03-29T01:00:00Z"


# --------------------------------------------------------------- validation


def test_valid_payload_passes() -> None:
    result = ev.validate_event(_payload())
    assert result.issues == ()
    assert result.event is not None and result.event.event_id == GOLDEN[FIRST_ROW]


@pytest.mark.parametrize(
    ("raw", "code"),
    [
        (b"{not json", "invalid_json"),
        (b"\xff\xfe", "invalid_json"),
        (b"1" * 5_000, "invalid_json"),  # more digits than Python converts
        (b"[1, 2]", "not_an_object"),
    ],
)
def test_decode_rejects_bad_bytes(raw: bytes, code: str) -> None:
    result = ev.decode_event(raw)
    assert result.event is None
    assert [(i.field, i.code) for i in result.issues] == [("", code)]


def test_decode_reports_non_finite_tokens() -> None:
    raw = ev.encode_event(ev.build_event(FIRST_ROW, _values())).replace(b'"TP2":1.5', b'"TP2":NaN')
    assert [(i.field, i.code) for i in ev.decode_event(raw).issues] == [
        ("sensor_data.TP2", "non_finite_value")
    ]


def test_deeply_nested_json_is_reported_not_raised() -> None:
    assert ev.decode_event(b"[" * 100_000 + b"]" * 100_000).issues[0].code in (
        "invalid_json",
        "not_an_object",
    )


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({"event_id": "abc"}, [("event_id", "invalid_event_id")]),
        ({"event_id": "mp3-" + "0" * 32}, [("event_id", "event_id_mismatch")]),
        ({"machine_id": " "}, [("machine_id", "empty_machine_id")]),
        ({"machine_id": "\ud800"}, [("machine_id", "invalid_machine_id")]),
        ({"machine_id": "m" * 129}, [("machine_id", "invalid_machine_id")]),
        ({"machine_id": "OTHER"}, [("event_id", "event_id_mismatch")]),
        ({"timestamp": "2020-02-01 00:00:00"}, [("timestamp", "invalid_timestamp")]),
        ({"timestamp": "2020-02-30T00:00:00Z"}, [("timestamp", "invalid_timestamp")]),
        ({"timestamp": 1580515200}, [("timestamp", "wrong_type")]),
        ({"source": "other"}, [("source", "invalid_source")]),
        ({"event_type": "ANOMALY"}, [("event_type", "invalid_event_type")]),
        ({"sensor_data": []}, [("sensor_data", "wrong_type")]),
        ({"extra": 1}, [("extra", "unexpected_field")]),
    ],
)
def test_field_issue_codes(overrides: dict[str, object], expected: list[tuple[str, str]]) -> None:
    assert _codes(_payload(**overrides)) == expected


@pytest.mark.parametrize(
    ("sensors", "expected"),
    [
        ({"TP2": None}, [("sensor_data.TP2", "missing_sensor")]),
        ({"TP2": "1.5"}, [("sensor_data.TP2", "wrong_type")]),
        ({"COMP": True}, [("sensor_data.COMP", "wrong_type")]),
        ({"TP2": float("inf")}, [("sensor_data.TP2", "non_finite_value")]),
        ({"TP2": 10**400}, [("sensor_data.TP2", "non_finite_value")]),
        ({"MPG": 2}, [("sensor_data.MPG", "invalid_digital_value")]),
        ({"Speed": 1.0}, [("sensor_data.Speed", "unexpected_sensor")]),
    ],
)
def test_sensor_issue_codes(sensors: dict[str, object], expected: list[tuple[str, str]]) -> None:
    payload = _payload()
    payload["sensor_data"] = {**payload["sensor_data"], **sensors}
    assert _codes(payload) == expected


def test_missing_sensor_and_missing_field() -> None:
    payload = _payload()
    del payload["sensor_data"]["Oil_level"]
    del payload["source"]
    assert _codes(payload) == [
        ("sensor_data.Oil_level", "missing_sensor"),
        ("source", "missing_field"),
    ]


def test_all_issues_are_collected_in_deterministic_order() -> None:
    payload = _payload(
        zeta=1,
        alpha=2,
        event_type=3,
        timestamp="bad",
        machine_id="",
        event_id="nope",
    )
    payload["sensor_data"] = {**payload["sensor_data"], "zz": 1, "aa": 1, "LPS": 3, "TP2": "x"}
    del payload["source"]

    assert _codes(payload) == [
        ("event_id", "invalid_event_id"),
        ("machine_id", "empty_machine_id"),
        ("timestamp", "invalid_timestamp"),
        ("sensor_data.TP2", "wrong_type"),
        ("sensor_data.LPS", "invalid_digital_value"),
        ("sensor_data.aa", "unexpected_sensor"),
        ("sensor_data.zz", "unexpected_sensor"),
        ("source", "missing_field"),
        ("event_type", "wrong_type"),
        ("alpha", "unexpected_field"),
        ("zeta", "unexpected_field"),
    ]


def test_issues_never_echo_values() -> None:
    secret = "do-not-log-this"
    result = ev.validate_event(_payload(source=secret, extra=secret))
    assert secret not in repr(result.issues).replace("'extra'", "")


# ------------------------------------------------------------ row_to_event


def test_row_to_event_valid_row() -> None:
    result = ev.row_to_event(FIRST_ROW, _values())
    assert result.issues == ()
    assert result.event == ev.build_event(FIRST_ROW, _values())


def test_row_to_event_reports_bad_literal_without_raising() -> None:
    result = ev.row_to_event("2020-02-01T00:00:00", _values())
    assert result.event is None
    assert [(i.field, i.code) for i in result.issues] == [("timestamp", "invalid_timestamp")]


@pytest.mark.parametrize("machine", ["\ud800", "m" * (ev.MAX_MACHINE_ID_LENGTH + 1)])
def test_row_to_event_reports_an_unusable_machine_without_raising(machine: str) -> None:
    result = ev.row_to_event(FIRST_ROW, _values(TP2=10**400), machine)
    assert [(i.field, i.code) for i in result.issues] == [
        ("machine_id", "invalid_machine_id"),
        ("sensor_data.TP2", "non_finite_value"),
    ]


def test_the_longest_machine_id_is_valid() -> None:
    event = ev.build_event(FIRST_ROW, _values(), "é" * ev.MAX_MACHINE_ID_LENGTH)
    assert ev.decode_event(ev.encode_event(event)).event == event


def test_row_to_event_reports_bad_digital_value() -> None:
    result = ev.row_to_event(FIRST_ROW, _values(LPS=0.5))
    assert [(i.field, i.code) for i in result.issues] == [
        ("sensor_data.LPS", "invalid_digital_value")
    ]


def test_row_to_event_collects_several_issues_in_order() -> None:
    values = _values(TP2=float("nan"), COMP=2.0, Extra=1.0)
    del values["Oil_level"]

    result = ev.row_to_event("bad", values, machine_id=" ")

    assert [(i.field, i.code) for i in result.issues] == [
        ("machine_id", "empty_machine_id"),
        ("timestamp", "invalid_timestamp"),
        ("sensor_data.TP2", "non_finite_value"),
        ("sensor_data.COMP", "invalid_digital_value"),
        ("sensor_data.Oil_level", "missing_sensor"),
        ("sensor_data.Extra", "unexpected_sensor"),
    ]

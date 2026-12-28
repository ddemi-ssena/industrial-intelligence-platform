import base64
import dataclasses
import hashlib
import json
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest
from iip_core import events as ev
from iip_core import processing as pr

FIRST_ROW = "2020-02-01 00:00:00"
FIRST_ID = "mp3-81c3a74e278a3c000a0e70a7bb43b35d"
MACHINE = ev.DEFAULT_MACHINE_ID
KEY = MACHINE.encode()
# The first row of the pinned file, exactly as documented in docs/event-schema.md.
FIRST_VALUES: dict[str, object] = {
    "TP2": -0.0120000000000004,
    "TP3": 9.358,
    "H1": 9.34,
    "DV_pressure": -0.0240000000000009,
    "Reservoirs": 9.358,
    "Oil_temperature": 53.60000000000001,
    "Motor_current": 0.04,
    "COMP": 1.0,
    "DV_eletric": 0.0,
    "Towers": 1.0,
    "MPG": 1.0,
    "LPS": 0.0,
    "Pressure_switch": 1.0,
    "Oil_level": 1.0,
    "Caudal_impulses": 1.0,
}
GOLDEN_PROCESSED = (
    '{"event_id":"mp3-81c3a74e278a3c000a0e70a7bb43b35d","machine_id":"METROPT_COMPRESSOR_01",'
    '"timestamp":"2020-02-01T00:00:00Z","sensor_data":{"TP2":-0.0120000000000004,"TP3":9.358,'
    '"H1":9.34,"DV_pressure":-0.0240000000000009,"Reservoirs":9.358,'
    '"Oil_temperature":53.60000000000001,"Motor_current":0.04,"COMP":1,"DV_eletric":0,'
    '"Towers":1,"MPG":1,"LPS":0,"Pressure_switch":1,"Oil_level":1,"Caudal_impulses":1},'
    '"source":"metropt3","event_type":"SENSOR_READING","processing_version":"1"}'
)


def _raw(**sensor_overrides: object) -> bytes:
    values = {**FIRST_VALUES, **sensor_overrides}
    return ev.encode_event(ev.build_event(FIRST_ROW, values))


def _bad(**sensor_overrides: object) -> bytes:
    payload = json.loads(_raw())
    payload["sensor_data"].update(sensor_overrides)
    return json.dumps(payload, separators=(",", ":")).encode()


def _codes(outcome: pr.RawOutcome) -> list[tuple[str, str]]:
    assert outcome.processed is None
    return [(i.field, i.code) for i in outcome.issues]


# ------------------------------------------------------------------ processed form


def test_first_row_processes_to_the_golden_bytes() -> None:
    outcome = pr.process_raw(KEY, _raw())
    assert outcome.issues == ()
    assert outcome.processed == GOLDEN_PROCESSED.encode()
    assert (outcome.event_id, outcome.machine_id) == (FIRST_ID, MACHINE)
    assert outcome.timestamp == datetime(2020, 2, 1, tzinfo=UTC)


def test_processing_is_deterministic_and_keeps_analog_values() -> None:
    first = pr.process_raw(KEY, _raw())
    assert pr.process_raw(KEY, _raw()) == first
    assert first.processed is not None
    data = json.loads(first.processed)["sensor_data"]
    assert all(data[n] == FIRST_VALUES[n] for n in ev.ANALOG_SENSORS)
    assert all(type(data[n]) is int for n in ev.DIGITAL_SENSORS)


# ------------------------------------------------------------------ rejections


@pytest.mark.parametrize(
    "value", [None, b"", b"not json", b"\xff\xfe", b"[" * 100_000, b"1" * 5_000]
)
def test_unparseable_values_are_invalid_json(value: bytes | None) -> None:
    outcome = pr.process_raw(KEY, value)
    assert _codes(outcome) == [("", "invalid_json")]
    assert (outcome.event_id, outcome.machine_id, outcome.timestamp) == (None, None, None)


def test_validation_issues_pass_through_with_parsed_context() -> None:
    outcome = pr.process_raw(KEY, _bad(LPS=0.5))
    assert _codes(outcome) == [("sensor_data.LPS", "invalid_digital_value")]
    assert (outcome.event_id, outcome.machine_id) == (FIRST_ID, MACHINE)
    assert outcome.timestamp == datetime(2020, 2, 1, tzinfo=UTC)


def test_malformed_context_fields_are_not_carried() -> None:
    payload = json.loads(_raw())
    payload.update(event_id="nope", machine_id="  ", timestamp="2020-02-30T00:00:00Z")
    outcome = pr.process_raw(KEY, json.dumps(payload).encode())
    assert (outcome.event_id, outcome.machine_id, outcome.timestamp) == (None, None, None)
    assert ("key", "key_mismatch") not in _codes(outcome)


@pytest.mark.parametrize("machine", ["\ud800", "é" * 150_000])
def test_an_unusable_machine_id_is_rejected_and_not_carried(machine: str) -> None:
    payload = {**json.loads(_raw()), "machine_id": machine}
    outcome = pr.process_raw(b"k", json.dumps(payload).encode())
    assert _codes(outcome) == [("machine_id", "invalid_machine_id")]
    assert outcome.machine_id is None and pr.dlq_key(outcome, b"k") == b"k"


def test_an_integer_beyond_the_float_range_is_rejected() -> None:
    assert _codes(pr.process_raw(KEY, _bad(TP2=10**400))) == [
        ("sensor_data.TP2", "non_finite_value")
    ]


@pytest.mark.parametrize("key", [None, b"OTHER", b"\xff"])
def test_key_must_equal_machine_id(key: bytes | None) -> None:
    assert _codes(pr.process_raw(key, _raw())) == [("key", "key_mismatch")]


def test_key_issue_comes_after_field_issues() -> None:
    payload = json.loads(_bad(LPS=0.5))
    payload["extra"] = 1
    codes = _codes(pr.process_raw(b"OTHER", json.dumps(payload).encode()))
    assert codes == [
        ("sensor_data.LPS", "invalid_digital_value"),
        ("extra", "unexpected_field"),
        ("key", "key_mismatch"),
    ]


@pytest.mark.parametrize(
    ("name", "low", "high"),
    [
        ("TP2", -1.0, 20.0),
        ("Reservoirs", -1.0, 20.0),
        ("Oil_temperature", -40.0, 150.0),
        ("Motor_current", -1.0, 50.0),
    ],
)
def test_bounds_are_inclusive(name: str, low: float, high: float) -> None:
    assert pr.process_raw(KEY, _raw(**{name: low})).processed is not None
    assert pr.process_raw(KEY, _raw(**{name: high})).processed is not None
    above = _codes(pr.process_raw(KEY, _raw(**{name: high + 0.001})))
    below = _codes(pr.process_raw(KEY, _raw(**{name: low - 0.001})))
    assert above == below == [(f"sensor_data.{name}", "out_of_range")]


def test_every_analog_sensor_has_bounds() -> None:
    assert tuple(pr.ANALOG_BOUNDS) == ev.ANALOG_SENSORS


def test_range_issues_are_in_sensor_order_before_the_key() -> None:
    outcome = pr.process_raw(None, _raw(Motor_current=99.0, TP2=-5.0))
    assert _codes(outcome) == [
        ("sensor_data.TP2", "out_of_range"),
        ("sensor_data.Motor_current", "out_of_range"),
        ("key", "key_mismatch"),
    ]
    assert outcome.event_id == FIRST_ID


# ------------------------------------------------------------------ processor DLQ record


def test_processor_dlq_record_shape_and_determinism() -> None:
    value = _bad(LPS=0.5)
    outcome = pr.process_raw(KEY, value)
    record = pr.processor_dlq_record(outcome, "sensor.raw", 2, 41, KEY, value)
    assert record == pr.processor_dlq_record(outcome, "sensor.raw", 2, 41, KEY, value)
    parsed = json.loads(record)
    assert list(parsed) == [
        "stage",
        "issues",
        "event_id",
        "machine_id",
        "timestamp",
        "source_topic",
        "source_partition",
        "source_offset",
        "key",
        "original_text",
    ]
    assert parsed["stage"] == "processor"
    assert parsed["issues"] == [{"field": "sensor_data.LPS", "code": "invalid_digital_value"}]
    assert (parsed["event_id"], parsed["machine_id"]) == (FIRST_ID, MACHINE)
    assert parsed["timestamp"] == "2020-02-01T00:00:00Z"
    assert (parsed["source_partition"], parsed["source_offset"]) == (2, 41)
    assert parsed["key"] == MACHINE and parsed["original_text"] == value.decode()
    assert pr.dlq_key(outcome, b"ignored") == KEY


def test_non_utf8_message_is_kept_as_base64() -> None:
    value, key = b"\xff\x00bad", b"\xfe"
    outcome = pr.process_raw(key, value)
    parsed = json.loads(pr.processor_dlq_record(outcome, "sensor.raw", 0, 7, key, value))
    assert parsed["key"] is None and "original_text" not in parsed
    assert base64.b64decode(parsed["original_base64"]) == value
    assert (parsed["event_id"], parsed["machine_id"], parsed["timestamp"]) == (None, None, None)
    assert pr.dlq_key(outcome, key) == key


def test_none_value_is_recorded_as_empty_text() -> None:
    outcome = pr.process_raw(None, None)
    parsed = json.loads(pr.processor_dlq_record(outcome, "sensor.raw", 0, 0, None, None))
    assert parsed["original_text"] == "" and parsed["key"] is None
    assert pr.dlq_key(outcome, None) is None


def _record(value: bytes) -> tuple[bytes, dict[str, object]]:
    raw = pr.processor_dlq_record(pr.process_raw(KEY, value), "sensor.raw", 0, 9, KEY, value)
    return raw, json.loads(raw)


def test_an_oversized_text_value_is_truncated_and_stays_small() -> None:
    value = b"\x01" * 200_000  # valid UTF-8, six bytes per character once JSON-escaped
    raw, parsed = _record(value)
    assert len(raw) < 512 * 1024
    assert parsed["original_text"] == "\x01" * pr.MAX_ORIGINAL_BYTES
    assert (parsed["original_truncated"], parsed["original_size"]) == (True, 200_000)
    assert list(parsed)[-3:] == ["original_text", "original_truncated", "original_size"]


def test_an_oversized_binary_value_keeps_a_base64_prefix() -> None:
    value = b"\xff" + bytes(range(256)) * 400  # not UTF-8, 102,401 bytes
    _, parsed = _record(value)
    assert "original_text" not in parsed
    assert base64.b64decode(str(parsed["original_base64"])) == value[: pr.MAX_ORIGINAL_BYTES]
    assert parsed["original_size"] == len(value) and parsed["original_truncated"] is True


def test_a_cut_inside_a_multibyte_character_drops_only_that_character() -> None:
    value = b"a" * (pr.MAX_ORIGINAL_BYTES - 1) + "€".encode() + b"tail"  # € is 3 bytes
    _, parsed = _record(value)
    assert parsed["original_text"] == "a" * (pr.MAX_ORIGINAL_BYTES - 1)
    assert parsed["original_size"] == len(value)


def test_a_value_at_the_limit_is_embedded_whole_without_new_fields() -> None:
    value = b"b" * pr.MAX_ORIGINAL_BYTES
    _, parsed = _record(value)
    assert parsed["original_text"] == value.decode()
    assert "original_truncated" not in parsed and "original_size" not in parsed


def _with_unknown_fields(names: list[str], **overrides: object) -> bytes:
    payload = {**json.loads(_raw()), **overrides, **dict.fromkeys(names, 1)}
    return json.dumps(payload, separators=(",", ":")).encode()


def test_many_issues_are_cut_and_counted() -> None:
    _, parsed = _record(_with_unknown_fields([f"f{i:05d}" for i in range(25_000)]))
    issues = parsed["issues"]
    assert isinstance(issues, list) and len(issues) == pr.MAX_ISSUES
    assert issues[0] == {"field": "f00000", "code": "unexpected_field"}
    assert parsed["issues_total"] == 25_000


def test_exactly_the_issue_limit_adds_no_field() -> None:
    _, parsed = _record(_with_unknown_fields([f"f{i}" for i in range(pr.MAX_ISSUES)]))
    assert "issues_total" not in parsed


def test_an_issue_field_name_is_bounded_and_storable() -> None:
    raw, parsed = _record(_with_unknown_fields(["\ud800" + "x" * 1_000]))
    assert parsed["issues"] == [{"field": "?" + "x" * 199, "code": "unexpected_field"}]
    assert pr.dq_entry(raw).stage == "processor"


@pytest.mark.parametrize(
    ("key", "embedded"),
    [("a" * 1_023 + "é", "a" * 1_023), ("a" * 5_000, "a" * 1_024), (b"\xff" * 2_000, None)],
)
def test_a_long_key_is_cut_and_not_reused(key: str | bytes, embedded: str | None) -> None:
    raw_key = key if isinstance(key, bytes) else key.encode()
    outcome = pr.process_raw(raw_key, b"bad")
    parsed = json.loads(pr.processor_dlq_record(outcome, "sensor.raw", 0, 1, raw_key, b"bad"))
    assert (parsed["key"], parsed["key_size"]) == (embedded, len(raw_key))
    assert pr.dlq_key(outcome, raw_key) is None


def test_a_key_at_the_limit_is_kept_whole() -> None:
    key = b"k" * pr.MAX_KEY_BYTES
    outcome = pr.process_raw(key, b"bad")
    parsed = json.loads(pr.processor_dlq_record(outcome, "sensor.raw", 0, 1, key, b"bad"))
    assert parsed["key"] == key.decode() and "key_size" not in parsed
    assert pr.dlq_key(outcome, key) == key


def test_the_largest_record_and_key_fit_in_a_kafka_message() -> None:
    names = [f"{i:03d}" + "\U0001f600" * 300 for i in range(300)]  # 12 bytes per character
    value = b"\x01" * 70_000  # six bytes per character
    key = b"\x01" * pr.MAX_KEY_BYTES
    issues = pr.process_raw(key, _with_unknown_fields(names, machine_id="")).issues
    outcome = pr.RawOutcome(None, issues, FIRST_ID, "\U0001f600" * ev.MAX_MACHINE_ID_LENGTH)
    record = pr.processor_dlq_record(outcome, "sensor.raw", 0, 1, key, value)
    message_key = pr.dlq_key(outcome, key)
    assert message_key is not None
    assert 600_000 < len(record) + len(message_key) < 1_000_000
    assert pr.dq_entry(record).stage == "processor"


def test_a_truncated_record_is_still_a_processor_entry() -> None:
    raw, parsed = _record(b"\x01" * 200_000)
    entry = pr.dq_entry(raw)
    assert entry.stage == "processor"
    assert [{"field": i.field, "code": i.code} for i in entry.issues] == parsed["issues"]
    assert entry.record == parsed and entry.record_text is None


# ------------------------------------------------------------------ data-quality entries


def _id(value: bytes) -> str:
    return "dq-" + hashlib.sha256(value).hexdigest()[:32]


def _producer_record(**overrides: Any) -> bytes:
    record: dict[str, Any] = {
        "stage": "producer",
        "issues": [{"field": "sensor_data.LPS", "code": "invalid_digital_value"}],
        "machine_id": MACHINE,
        "source_row": 0,
        "source_timestamp": FIRST_ROW,
        "original": {**FIRST_VALUES, "LPS": 0.5},
    }
    record.update(overrides)
    return json.dumps(record, separators=(",", ":")).encode()


def test_producer_record_derives_event_id_and_timestamp() -> None:
    value = _producer_record()
    entry = pr.dq_entry(value)
    assert entry.id == _id(value)
    assert (entry.stage, entry.reason) == ("producer", "invalid_digital_value")
    assert entry.issues == (ev.ValidationIssue("sensor_data.LPS", "invalid_digital_value"),)
    assert (entry.event_id, entry.machine_id) == (FIRST_ID, MACHINE)
    assert entry.timestamp == datetime(2020, 2, 1, tzinfo=UTC)
    assert entry.record == json.loads(value) and entry.record_text is None


def test_producer_record_with_a_bad_timestamp_has_no_event_id() -> None:
    entry = pr.dq_entry(
        _producer_record(
            source_timestamp="garbage",
            issues=[
                {"field": "timestamp", "code": "invalid_timestamp"},
                {"field": "sensor_data.TP2", "code": "missing_sensor"},
            ],
        )
    )
    assert entry.stage == "producer"
    assert entry.reason == "invalid_timestamp,missing_sensor"
    assert (entry.event_id, entry.timestamp, entry.machine_id) == (None, None, MACHINE)


def test_processor_record_round_trips() -> None:
    raw = _raw(Motor_current=99.0)
    value = pr.processor_dlq_record(pr.process_raw(KEY, raw), "sensor.raw", 1, 5, KEY, raw)
    entry = pr.dq_entry(value)
    assert (entry.stage, entry.reason) == ("processor", "out_of_range")
    assert (entry.event_id, entry.machine_id) == (FIRST_ID, MACHINE)
    assert entry.timestamp == datetime(2020, 2, 1, tzinfo=UTC)
    assert entry.id == _id(value)


def test_processor_record_with_null_context() -> None:
    value = pr.processor_dlq_record(pr.process_raw(None, b"x"), "sensor.raw", 0, 0, None, b"x")
    entry = pr.dq_entry(value)
    assert (entry.stage, entry.reason) == ("processor", "invalid_json")
    assert (entry.event_id, entry.machine_id, entry.timestamp) == (None, None, None)


@pytest.mark.parametrize(
    "value",
    [
        None,
        b"",
        b"not json",
        b"\xff",
        b"[1,2]",
        b'{"stage":"other","issues":[]}',
        b'{"stage":"producer","issues":"x"}',
        b'{"stage":"producer","issues":[{"field":"a"}]}',
        b'{"stage":"producer","issues":[],"original":{"$where":1}}',
        b'{"stage":"processor","issues":[],"a.b":1}',
        b'{"stage":"producer","issues":[],"x":{"a\\u0000b":1}}',
        b'{"stage":"producer","issues":[],"x":9223372036854775808}',
        b'{"stage":"producer","issues":[],"x":-9223372036854775809}',
        b'{"stage":"producer","issues":[],"x":' + b"1" * 5_000 + b"}",
        b'{"stage":"producer","issues":[],"x":["\\ud800"]}',
        b'{"stage":"producer","issues":[],"\\ud800":1}',
        b'{"stage":"producer","issues":[],"machine_id":"\\ud800",'
        b'"source_timestamp":"2020-02-01 00:00:00"}',
        b'{"stage":"producer","issues":[],"x":' + b"[" * 50 + b"]" * 50 + b"}",
    ],
)
def test_anything_else_is_unknown_and_kept_as_text(value: bytes | None) -> None:
    entry = pr.dq_entry(value)
    assert (entry.stage, entry.reason) == ("unknown", "unparseable_dlq_record")
    assert entry.issues == () and entry.record is None
    assert entry.record_text == (value or b"").decode("utf-8", "replace")
    assert entry.id == _id(value or b"")


def test_a_record_at_the_storage_limits_is_kept_as_a_document() -> None:
    value = (
        b'{"stage":"producer","issues":[],"low":-9223372036854775808,"high":9223372036854775807,'
        b'"nul":"a\\u0000b","deep":' + b"[" * 49 + b"]" * 49 + b"}"
    )
    entry = pr.dq_entry(value)
    assert entry.stage == "producer" and entry.record == json.loads(value)


def test_same_record_gives_the_same_entry_id() -> None:
    assert pr.dq_entry(_producer_record()).id == pr.dq_entry(_producer_record()).id
    assert pr.dq_entry(_producer_record()).id != pr.dq_entry(_producer_record(source_row=1)).id


# ------------------------------------------------------------------ sensor_readings document


def test_reading_document_has_exactly_the_documented_fields_and_types() -> None:
    outcome = pr.process_raw(KEY, _raw())
    assert outcome.event is not None
    doc = pr.reading_document(outcome.event, 3)
    assert set(doc) == {
        "timestamp",
        "meta",
        "event_id",
        "token",
        "processing_version",
        *ev.ANALOG_SENSORS,
        *ev.DIGITAL_SENSORS,
    }
    assert doc["timestamp"] == datetime(2020, 2, 1, tzinfo=UTC)
    assert doc["meta"] == {"machine_id": MACHINE, "source": "metropt3"}
    assert (doc["event_id"], doc["token"], doc["processing_version"]) == (FIRST_ID, 3, "1")
    assert all(type(doc[n]) is float for n in ev.ANALOG_SENSORS)
    assert all(type(doc[n]) is int and doc[n] in (0, 1) for n in ev.DIGITAL_SENSORS)


def test_reading_document_stores_integer_analogs_as_floats() -> None:
    values: dict[str, Any] = dict.fromkeys(ev.ANALOG_SENSORS, 0)
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1))
    event = ev.build_event("2020-02-01 00:00:10", values)
    doc = pr.reading_document(event, 1)
    assert all(type(doc[n]) is float and doc[n] == 0.0 for n in ev.ANALOG_SENSORS)
    assert all(doc[n] == 1 for n in ev.DIGITAL_SENSORS)


@pytest.mark.parametrize("token", [0, -1, True, 1.0, "1"])
def test_reading_document_rejects_bad_tokens(token: Any) -> None:
    outcome = pr.process_raw(KEY, _raw())
    assert outcome.event is not None
    with pytest.raises(ValueError):
        pr.reading_document(outcome.event, token)


def test_only_processed_outcomes_carry_the_event() -> None:
    assert pr.process_raw(KEY, _raw()).event is not None
    assert pr.process_raw(KEY, b"not json").event is None
    assert pr.process_raw(b"other", _raw()).event is None


def test_live_fields_are_the_documented_strings() -> None:
    outcome = pr.process_raw(KEY, _raw())
    assert outcome.event is not None
    fields = pr.live_fields(outcome.event)
    assert set(fields) == {
        "event_id",
        "timestamp",
        "ts_ms",
        "processing_version",
        *ev.ANALOG_SENSORS,
        *ev.DIGITAL_SENSORS,
    }
    assert fields["event_id"] == FIRST_ID
    assert fields["timestamp"] == "2020-02-01T00:00:00Z"
    assert fields["ts_ms"] == "1580515200000"
    assert fields["processing_version"] == pr.PROCESSING_VERSION
    assert fields["Oil_temperature"] == "53.60000000000001"
    assert fields["COMP"] == "1"
    assert fields["LPS"] == "0"


def test_live_fields_write_integer_analogs_as_floats() -> None:
    values: dict[str, Any] = dict.fromkeys(ev.ANALOG_SENSORS, 0)
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1))
    fields = pr.live_fields(ev.build_event("2020-02-01 00:00:10", values))
    assert all(fields[n] == "0.0" for n in ev.ANALOG_SENSORS)
    assert all(fields[n] == "1" for n in ev.DIGITAL_SENSORS)
    assert fields["ts_ms"] == "1580515210000"


def test_live_delta_keeps_full_float_precision() -> None:
    outcome = pr.process_raw(KEY, _raw())
    assert outcome.event is not None
    delta = json.loads(pr.live_delta(outcome.event))
    assert list(delta) == ["event_id", "machine_id", "timestamp", "sensors"]
    assert delta["event_id"] == FIRST_ID
    assert delta["machine_id"] == MACHINE
    assert delta["timestamp"] == "2020-02-01T00:00:00Z"
    assert delta["sensors"]["Oil_temperature"] == 53.60000000000001
    assert delta["sensors"]["COMP"] == 1
    assert list(delta["sensors"]) == list(ev.SENSOR_NAMES)


@pytest.mark.parametrize(
    "ts",
    [datetime(2020, 2, 1), datetime(2020, 2, 1, tzinfo=timezone(timedelta(hours=1)))],
)
def test_live_state_rejects_naive_or_non_utc_timestamps(ts: datetime) -> None:
    outcome = pr.process_raw(KEY, _raw())
    assert outcome.event is not None
    event = dataclasses.replace(outcome.event, timestamp=ts)
    with pytest.raises(ValueError):
        pr.live_fields(event)
    with pytest.raises(ValueError):
        pr.live_delta(event)


def test_live_fields_from_a_stored_reading_match_the_applied_hash() -> None:
    outcome = pr.process_raw(KEY, _raw(Oil_temperature=53.60000000000001))
    assert outcome.event is not None
    doc = pr.reading_document(outcome.event, 1)
    assert pr.live_fields_from_reading(doc) == pr.live_fields(outcome.event)
    assert pr.live_fields_from_reading(doc)["Oil_temperature"] == "53.60000000000001"
    assert pr.live_fields_from_reading({**doc, "processing_version": "0"})[
        "processing_version"
    ] == ("0")


def test_live_fields_from_a_stored_reading_reject_a_naive_timestamp() -> None:
    outcome = pr.process_raw(KEY, _raw())
    assert outcome.event is not None
    doc = pr.reading_document(outcome.event, 1)
    with pytest.raises(ValueError):
        pr.live_fields_from_reading({**doc, "timestamp": datetime(2020, 2, 1)})

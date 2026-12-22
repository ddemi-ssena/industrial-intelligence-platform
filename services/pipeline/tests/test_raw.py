from collections.abc import Callable
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pyarrow as pa
import pytest
from bson import Int64, ObjectId
from iip_core import events as ev
from iip_pipeline import raw

Doc = dict[str, Any]


def test_a_reading_becomes_one_row_with_every_column(reading: Callable[..., Doc]) -> None:
    oid = ObjectId("65a000000000000000000001")
    doc = reading(second=10, token=3, oid=oid)
    row = raw.reading_row(doc)
    assert list(row) == raw.READINGS_SCHEMA.names
    assert row["_id"] == "65a000000000000000000001"
    assert row["event_id"] == doc["event_id"]
    assert row["timestamp"] == datetime(2020, 2, 1, 0, 0, 10, tzinfo=UTC)
    assert row["machine_id"] == ev.DEFAULT_MACHINE_ID
    assert row["source"] == doc["meta"]["source"]
    assert row["token"] == 3
    assert row["TP2"] == 2.25
    assert row["COMP"] == 0 and row["Towers"] == 1
    pa.Table.from_pylist([row], schema=raw.READINGS_SCHEMA)  # fits the schema


def test_a_bson_long_token_and_another_offset_are_accepted(reading: Callable[..., Doc]) -> None:
    doc = reading()
    doc["token"] = Int64(7)
    doc["timestamp"] = datetime(2020, 2, 1, 3, 0, tzinfo=timezone(timedelta(hours=3)))
    row = raw.reading_row(doc)
    assert row["token"] == 7
    assert row["timestamp"] == datetime(2020, 2, 1, 0, 0, tzinfo=UTC)


def _drop(doc: Doc, key: str) -> None:
    del doc[key]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda d: _drop(d, "token"), "missing field(s) token"),
        (lambda d: d.update(extra=1), "unexpected field(s) extra"),
        (lambda d: d["meta"].pop("source"), "meta: missing field(s) source"),
        (lambda d: d.update(meta="x"), "meta is not an object"),
        (lambda d: d.update(token=0), "token is below 1"),
        (lambda d: d.update(token=True), "token is not an integer"),
        (lambda d: d.update(event_id=5), "event_id is not a string"),
        (lambda d: d.update(timestamp=datetime(2020, 1, 1)), "timestamp is not a timezone-aware"),
        (lambda d: d.update(TP2=float("nan")), "TP2 is not a finite double"),
        (lambda d: d.update(TP2=2), "TP2 is not a finite double"),
        (lambda d: d.update(COMP=2), "COMP is not 0 or 1"),
        (lambda d: d.update(COMP=1.0), "COMP is not an integer"),
    ],
)
def test_a_reading_with_the_wrong_shape_names_its_id(
    change: Callable[[Doc], object], message: str, reading: Callable[..., Doc]
) -> None:
    doc = reading(oid=ObjectId("65a000000000000000000002"))
    change(doc)
    with pytest.raises(raw.RawShapeError, match="65a000000000000000000002") as caught:
        raw.reading_row(doc)
    assert message in str(caught.value)


def test_a_failure_becomes_one_row_with_its_source_flattened(failure: Callable[..., Doc]) -> None:
    doc = failure(row=2)
    row = raw.event_row(doc)
    assert list(row) == raw.EVENTS_SCHEMA.names
    assert row["_id"] == doc["_id"]
    assert row["event_type"] == "failure"
    assert row["start"] == datetime(2020, 4, 18, tzinfo=UTC)
    assert row["failure_type"] == "air_leak" and row["severity"] == "high_stress"
    assert row["source_row"] == 2
    assert row["source_failure"] == "Air leak"
    assert row["source_report"] == "Maintenance on 8Jun at 16:00"
    pa.Table.from_pylist([row], schema=raw.EVENTS_SCHEMA)


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda d: d.update(event_type="anomaly"), "unknown event_type 'anomaly'"),
        (lambda d: _drop(d, "event_type"), "missing field(s) _id or event_type"),
        (lambda d: _drop(d, "end"), "missing field(s) end"),
        (lambda d: d.update(note="x"), "unexpected field(s) note"),
        (lambda d: d["source"].pop("report"), "source: missing field(s) report"),
        (lambda d: d["source"].update(row="1"), "source.row is not an integer"),
        (lambda d: d.update(severity=None), "severity is not a string"),
    ],
)
def test_a_machine_event_with_the_wrong_shape_names_its_id(
    change: Callable[[Doc], object], message: str, failure: Callable[..., Doc]
) -> None:
    doc = failure()
    change(doc)
    with pytest.raises(raw.RawShapeError, match=doc["_id"]) as caught:
        raw.event_row(doc)
    assert message in str(caught.value)


def test_a_reading_without_an_object_id_is_rejected(reading: Callable[..., Doc]) -> None:
    doc = reading()
    doc["_id"] = "text"
    with pytest.raises(raw.RawShapeError, match="_id='text': _id is not an ObjectId"):
        raw.reading_row(doc)

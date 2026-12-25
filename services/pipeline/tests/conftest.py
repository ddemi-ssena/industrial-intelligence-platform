"""Documents shaped exactly like the stored ones, built by the same code that writes them."""

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import pytest
from bson import ObjectId
from iip_core import events as ev
from iip_core.anomalies import anomaly_document
from iip_core.machine_events import failure_event
from iip_core.processing import reading_document

Doc = dict[str, Any]


def reading(second: int = 0, token: int = 1, oid: ObjectId | None = None) -> Doc:
    """A `sensor_readings` document as MongoDB returns it (with its `_id`)."""
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 2.25)
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1.0))
    values["COMP"] = 0.0
    event = ev.build_event(f"2020-02-01 00:00:{second:02d}", values)
    doc: Doc = {"_id": oid or ObjectId(), **reading_document(event, token)}
    return doc


def failure(row: int = 1) -> Doc:
    return dict(
        failure_event(
            row=row,
            source_nr="#1",
            start=datetime(2020, 4, 18, tzinfo=UTC),
            end=datetime(2020, 4, 18, 23, 59, tzinfo=UTC),
            failure="Air leak",
            severity="High stress",
            report="Maintenance on 8Jun at 16:00",
            machine_id=ev.DEFAULT_MACHINE_ID,
            source_file="failure_intervals.csv",
        )
    )


def anomaly(ts: str = "2020-04-18 10:00:00", score: float = 0.75, version: str = "1") -> Doc:
    """A scorer anomaly record for the reading at source time `ts`, as
    `iip_core.anomalies.anomaly_document` writes it."""
    values: dict[str, object] = dict.fromkeys(ev.ANALOG_SENSORS, 2.25)
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 1.0))
    event = ev.build_event(ts, values)
    return dict(anomaly_document(event, score, "iip_anomaly_detector", version))


Factory = Callable[..., Doc]


@pytest.fixture(name="reading", scope="session")
def reading_fixture() -> Factory:
    return reading


@pytest.fixture(name="failure", scope="session")
def failure_fixture() -> Factory:
    return failure


@pytest.fixture(name="anomaly", scope="session")
def anomaly_fixture() -> Factory:
    return anomaly

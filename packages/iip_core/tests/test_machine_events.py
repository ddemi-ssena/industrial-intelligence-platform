from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest
from iip_core import machine_events as me

M = "METROPT_COMPRESSOR_01"


def _event(**overrides: Any) -> dict[str, object]:
    values: dict[str, Any] = {
        "row": 2,
        "source_nr": "#1",
        "start": datetime(2020, 5, 29, 23, 30),
        "end": datetime(2020, 5, 30, 6, 0),
        "failure": "Air Leak",
        "severity": "High stress",
        "report": "Maintenance on 30Apr at 12:00",
        "machine_id": M,
        "source_file": "failure_intervals.csv",
    }
    return me.failure_event(**{**values, **overrides})


def test_a_failure_record_is_normalised_and_keeps_its_source() -> None:
    start = datetime(2020, 5, 29, 23, 30, tzinfo=UTC)
    assert _event() == {
        "_id": f"failure:{M}:2",
        "machine_id": M,
        "event_type": "failure",
        "timestamp": start,
        "start": start,
        "end": datetime(2020, 5, 30, 6, 0, tzinfo=UTC),
        "failure_type": "air_leak",
        "severity": "high_stress",
        "source": {
            "file": "failure_intervals.csv",
            "row": 2,
            "source_nr": "#1",
            "failure": "Air Leak",
            "severity": "High stress",
            "report": "Maintenance on 30Apr at 12:00",
        },
    }


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Air leak", "air_leak"),
        ("Air Leak", "air_leak"),
        ("  High  stress ", "high_stress"),
        ("Oil-level (low)", "oil_level_low"),
        ("2nd stage", "2nd_stage"),
    ],
)
def test_normalise(text: str, expected: str) -> None:
    assert me.normalise(text) == expected


@pytest.mark.parametrize("text", ["", "  ", "--"])
def test_text_without_letters_or_digits_is_rejected(text: str) -> None:
    with pytest.raises(ValueError, match="cannot normalise"):
        me.normalise(text)


def test_utc_aware_times_are_kept_and_an_empty_report_stays_empty() -> None:
    start = datetime(2020, 4, 18, tzinfo=UTC)
    event = _event(start=start, end=start + timedelta(hours=1), report="")
    assert event["timestamp"] == start and event["source"]["report"] == ""  # type: ignore[index]


@pytest.mark.parametrize(
    "overrides",
    [
        {"end": datetime(2020, 5, 29, 23, 30)},  # equal to start
        {"end": datetime(2020, 5, 29, 23, 0)},  # before start
        {"start": datetime(2020, 5, 29, 23, 30, tzinfo=timezone(timedelta(hours=2)))},
        {"row": 0},
        {"row": True},
        {"machine_id": " "},
        {"failure": ""},
    ],
)
def test_invalid_records_raise(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        _event(**overrides)

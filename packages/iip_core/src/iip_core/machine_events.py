"""`machine_events` documents (docs/mongodb.md). Pure functions only; the loader owns I/O.

Failure records come from the documented intervals in `data/reference/failure_intervals.csv`.
Their times carry no timezone and are read as UTC, like the sensor timestamps (ADR-0004).
"""

import re
from datetime import UTC, datetime, timedelta
from typing import Final

FAILURE: Final = "failure"


def normalise(text: str) -> str:
    """Lower-case snake case: `Air Leak` and `Air leak` both become `air_leak`."""
    value = re.sub(r"[^a-z0-9]+", "_", text.strip().lower()).strip("_")
    if not value:
        raise ValueError(f"cannot normalise {text!r}: no letters or digits")
    return value


def _utc(moment: datetime) -> datetime:
    if moment.tzinfo is None:
        return moment.replace(tzinfo=UTC)
    if moment.utcoffset() != timedelta(0):
        raise ValueError(f"expected a UTC or naive datetime, got {moment!r}")
    return moment.astimezone(UTC)


def failure_id(machine_id: str, row: int) -> str:
    return f"{FAILURE}:{machine_id}:{row}"


def failure_event(
    *,
    row: int,
    source_nr: str,
    start: datetime,
    end: datetime,
    failure: str,
    severity: str,
    report: str,
    machine_id: str,
    source_file: str,
) -> dict[str, object]:
    """One failure record. Raises `ValueError` when it cannot be a valid document."""
    if isinstance(row, bool) or not isinstance(row, int) or row < 1:
        raise ValueError(f"row must be a positive integer, got {row!r}")
    if not machine_id.strip():
        raise ValueError("machine_id is empty")
    begins, ends = _utc(start), _utc(end)
    if ends <= begins:
        raise ValueError(f"row {row}: end {ends} is not after start {begins}")
    return {
        "_id": failure_id(machine_id, row),
        "machine_id": machine_id,
        "event_type": FAILURE,
        "timestamp": begins,
        "start": begins,
        "end": ends,
        "failure_type": normalise(failure),
        "severity": normalise(severity),
        "source": {
            "file": source_file,
            "row": row,
            "source_nr": source_nr,
            "failure": failure,
            "severity": severity,
            "report": report,
        },
    }

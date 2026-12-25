"""Reads of the dbt mart exports, `<IIP_MARTS_DIR>/<mart>.parquet` (docs/pipeline.md, docs/api.md).

The API never opens `warehouse/iip.duckdb`: DuckDB has one writer, and the marts are exported to
Parquet for readers (ADR-0001). A request reads only the columns it needs. Two failures are told
apart: a mart that was never built (`MartMissingError`), and one that cannot be read or lacks a
column (`MartUnavailableError`), which is also what a file being rewritten by `dbt build` gives.
"""

from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.parquet as pq
from iip_core.events import wire_timestamp

HEALTH: Final = "fct_machine_health"
MACHINES: Final = "dim_machine"
ANOMALIES: Final = "fct_anomaly_events"

TREND_COLUMNS: Final = (
    "machine_id",
    "reading_date",
    "day_reading_count",
    "first_reading_at",
    "last_reading_at",
    "max_gap_seconds",
    "in_failure_window",
    "anomaly_count",
    "avg_oil_temperature",
    "avg_motor_current",
    "avg_reservoirs",
    "comp_on_ratio",
)


class MartMissingError(Exception):
    """A mart export does not exist: the ELT chain has not built it."""


class MartUnavailableError(Exception):
    """A mart export exists but cannot be read, or lacks a column."""


def _path(marts_dir: Path, mart: str) -> Path:
    path = marts_dir / f"{mart}.parquet"
    if not path.is_file():
        raise MartMissingError(path.name)
    return path


def _read(marts_dir: Path, mart: str, columns: Sequence[str], filters: Any = None) -> pa.Table:
    path = _path(marts_dir, mart)
    try:
        return pq.read_table(path, columns=list(columns), filters=filters)
    except (OSError, pa.ArrowException, KeyError, ValueError) as exc:
        raise MartUnavailableError(f"{path.name}: {type(exc).__name__}") from exc


def _rows(marts_dir: Path, mart: str, columns: Sequence[str], filters: Any = None) -> list[Any]:
    rows: list[Any] = _read(marts_dir, mart, columns, filters).to_pylist()
    return rows


def updated_at(marts_dir: Path, mart: str) -> str:
    """The export's last-modified time (UTC, seconds): when `dbt build` last wrote it."""
    path = _path(marts_dir, mart)
    try:
        moment = datetime.fromtimestamp(path.stat().st_mtime, UTC)
    except OSError as exc:
        raise MartUnavailableError(f"{path.name}: {type(exc).__name__}") from exc
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _wire(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise MartUnavailableError(f"a timestamp is not timezone-aware: {type(value).__name__}")
    return wire_timestamp(value.astimezone(UTC))


def _float(value: Any) -> float | None:
    return None if value is None else float(value)


def trends(
    marts_dir: Path,
    machine_id: str | None = None,
    start: date | None = None,
    end: date | None = None,
) -> dict[str, Any]:
    """Daily rows of `fct_machine_health`, ordered by date, then machine."""
    filters: list[tuple[str, str, Any]] = []
    if machine_id is not None:
        filters.append(("machine_id", "=", machine_id))
    if start is not None:
        filters.append(("reading_date", ">=", start))
    if end is not None:
        filters.append(("reading_date", "<=", end))
    rows = _rows(marts_dir, HEALTH, TREND_COLUMNS, filters or None)
    rows.sort(key=lambda r: (r["reading_date"], r["machine_id"]))
    items = [
        {
            "machine_id": r["machine_id"],
            "date": r["reading_date"].isoformat(),
            "reading_count": int(r["day_reading_count"]),
            "first_reading": _wire(r["first_reading_at"]),
            "last_reading": _wire(r["last_reading_at"]),
            "max_gap_seconds": _float(r["max_gap_seconds"]),
            "in_failure_window": bool(r["in_failure_window"]),
            "anomaly_count": int(r["anomaly_count"]),
            "avg_oil_temperature": _float(r["avg_oil_temperature"]),
            "avg_motor_current": _float(r["avg_motor_current"]),
            "avg_reservoirs": _float(r["avg_reservoirs"]),
            "comp_on_ratio": _float(r["comp_on_ratio"]),
        }
        for r in rows
    ]
    return {"items": items, "updated_at": updated_at(marts_dir, HEALTH)}


def history(marts_dir: Path) -> dict[str, Any]:
    """Totals over every machine: readings and failures (`dim_machine`), anomalies
    (`fct_anomaly_events`) and days with readings (`fct_machine_health`)."""
    machines = _rows(
        marts_dir,
        MACHINES,
        ("first_reading_at", "last_reading_at", "reading_count", "failure_event_count"),
    )
    anomaly_count = _read(marts_dir, ANOMALIES, ("anomaly_id",)).num_rows
    day_count = _read(marts_dir, HEALTH, ("reading_date",)).num_rows
    firsts = [m["first_reading_at"] for m in machines if m["first_reading_at"] is not None]
    lasts = [m["last_reading_at"] for m in machines if m["last_reading_at"] is not None]
    return {
        "reading_count": sum(int(m["reading_count"]) for m in machines),
        "anomaly_count": anomaly_count,
        "failure_event_count": sum(int(m["failure_event_count"]) for m in machines),
        "day_count": day_count,
        "first_reading": _wire(min(firsts)) if firsts else None,
        "last_reading": _wire(max(lasts)) if lasts else None,
        "updated_at": updated_at(marts_dir, HEALTH),
    }

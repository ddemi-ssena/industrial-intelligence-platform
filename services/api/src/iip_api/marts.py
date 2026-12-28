"""Reads of the dbt mart exports, `<IIP_MARTS_DIR>/<mart>.parquet` (docs/pipeline.md, docs/api.md).

The API never opens `warehouse/iip.duckdb`: DuckDB has one writer, and the marts are exported to
Parquet for readers (ADR-0001). A request reads only the columns it needs. Two failures are told
apart: a mart that was never built (`MartMissingError`), and one that cannot be read or lacks a
column (`MartUnavailableError`), which is also what a file being rewritten by `dbt build` gives.
"""

import math
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import pyarrow.parquet as pq
from iip_core.events import ANALOG_SENSORS, SENSOR_NAMES, wire_timestamp

HEALTH: Final = "fct_machine_health"
MACHINES: Final = "dim_machine"
ANOMALIES: Final = "fct_anomaly_events"
SENSOR_STATS: Final = "fct_sensor_daily_stats"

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
SENSOR_STATS_COLUMNS: Final = (
    "machine_id",
    "sensor",
    "reading_count",
    "min_value",
    "max_value",
    "avg_value",
    "stddev_value",
)
# The marts hold lowercased sensor names; the API uses the event schema's.
_SENSOR_INDEX: Final = {name.lower(): i for i, name in enumerate(SENSOR_NAMES)}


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


def _day_filters(
    machine_id: str | None, start: date | None, end: date | None
) -> list[tuple[str, str, Any]] | None:
    filters: list[tuple[str, str, Any]] = []
    if machine_id is not None:
        filters.append(("machine_id", "=", machine_id))
    if start is not None:
        filters.append(("reading_date", ">=", start))
    if end is not None:
        filters.append(("reading_date", "<=", end))
    return filters or None


def trends(
    marts_dir: Path,
    machine_id: str | None = None,
    start: date | None = None,
    end: date | None = None,
) -> dict[str, Any]:
    """Daily rows of `fct_machine_health`, ordered by date, then machine."""
    rows = _rows(marts_dir, HEALTH, TREND_COLUMNS, _day_filters(machine_id, start, end))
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


def _combine(days: list[dict[str, Any]]) -> dict[str, Any]:
    """One sensor's daily rows as the statistics of all their readings taken together.

    The mean is weighted by the daily counts. The sample variance adds the spread within each
    day, `(n - 1) * s^2`, to the spread of the daily means, `n * (m - M)^2`.
    """
    count = sum(d["reading_count"] for d in days)
    mean = math.fsum(d["reading_count"] * d["avg_value"] for d in days) / count
    squares = math.fsum(
        (d["reading_count"] - 1) * (d["stddev_value"] or 0.0) ** 2
        + d["reading_count"] * (d["avg_value"] - mean) ** 2
        for d in days
    )
    return {
        "reading_count": count,
        "day_count": len(days),
        "min": min(d["min_value"] for d in days),
        "max": max(d["max_value"] for d in days),
        "avg": mean,
        "stddev": math.sqrt(squares / (count - 1)) if count > 1 else None,
    }


def sensor_stats(
    marts_dir: Path,
    machine_id: str | None = None,
    start: date | None = None,
    end: date | None = None,
) -> dict[str, Any]:
    """Statistics per machine and sensor over the days of `fct_sensor_daily_stats` in the range,
    ordered by machine, then the event schema's sensor order."""
    groups: dict[tuple[str, int], list[dict[str, Any]]] = {}
    filters = _day_filters(machine_id, start, end)
    for row in _rows(marts_dir, SENSOR_STATS, SENSOR_STATS_COLUMNS, filters):
        index = _SENSOR_INDEX.get(row["sensor"])
        if index is None:
            raise MartUnavailableError(f"{SENSOR_STATS}: unknown sensor {row['sensor']!r}")
        if any(row[c] is None for c in ("reading_count", "min_value", "max_value", "avg_value")):
            raise MartUnavailableError(f"{SENSOR_STATS}: a statistic of {row['sensor']} is null")
        groups.setdefault((row["machine_id"], index), []).append(row)
    items = [
        {
            "machine_id": machine,
            "sensor": SENSOR_NAMES[index],
            "kind": "analog" if index < len(ANALOG_SENSORS) else "digital",
            **_combine(days),
        }
        for (machine, index), days in sorted(groups.items())
    ]
    return {"items": items, "updated_at": updated_at(marts_dir, SENSOR_STATS)}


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

"""Measure the pinned file against ADR-0004's event-identity rules and render the evidence."""

from dataclasses import dataclass

import pandas as pd
from iip_core import events
from iip_dataset import schema

from iip_ml.eda.markdown import num, records, table
from iip_ml.eda.profile import Ordering, ordering

COMMAND = "uv run python scripts/measure_identity.py"
LITERAL_PATTERN = r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}"
DST_START = pd.Timestamp("2020-03-29 00:00:00")
DST_END = pd.Timestamp("2020-03-29 04:00:00")
DST_STEP_S = 60.0
_GROUP_COLUMNS = ["key", "rows", "identical", "adjacent"]


@dataclass(frozen=True)
class LiteralFormat:
    matching: int
    not_matching: int


@dataclass(frozen=True)
class Groups:
    """Rows sharing a timestamp. `details` has one row per group (columns `_GROUP_COLUMNS`)."""

    count: int
    largest: int
    details: pd.DataFrame


@dataclass(frozen=True)
class DstWindow:
    rows: int
    largest_step_s: float | None
    long_steps: pd.DataFrame
    """Columns `previous`, `timestamp`, `seconds`: steps into a window row longer than 60 s."""


@dataclass(frozen=True)
class Ids:
    rows: int
    distinct: int
    first_timestamp: str
    first_id: str
    last_timestamp: str
    last_id: str


@dataclass(frozen=True)
class IdentityMeasurement:
    literal: LiteralFormat
    ordering: Ordering
    literal_groups: Groups
    parsed_groups: Groups
    case: str
    dst: DstWindow
    ids: Ids


def literal_format(df: pd.DataFrame) -> LiteralFormat:
    matches = df[schema.TIMESTAMP_COLUMN].astype(str).str.fullmatch(LITERAL_PATTERN)
    matching = int(matches.sum())
    return LiteralFormat(matching, len(df) - matching)


def same_timestamp_groups(df: pd.DataFrame, column: str) -> Groups:
    """Groups of rows sharing `column`, with value identity and file-order adjacency per group."""
    keyed = df.reset_index(drop=True)
    dup = keyed[keyed[column].duplicated(keep=False)]
    details = []
    for key, rows in dup.groupby(column, sort=True):
        positions = rows.index.to_series()
        sensors = rows[list(schema.SENSOR_COLUMNS)]
        details.append(
            {
                "key": str(key),
                "rows": len(rows),
                "identical": bool((sensors.nunique(dropna=False) <= 1).all()),
                "adjacent": bool((positions.diff().dropna() == 1).all()),
            }
        )
    frame = pd.DataFrame(details, columns=_GROUP_COLUMNS)
    largest = int(frame["rows"].max()) if len(frame) else 0
    return Groups(len(frame), largest, frame)


def classify(groups: Groups) -> str:
    """ADR-0004 case. G2 and G3 differ by pattern, which needs a human look, so they are joint."""
    if groups.count == 0:
        return "G0"
    if bool(groups.details["identical"].all()) and bool(groups.details["adjacent"].all()):
        return "G1"
    return "G2 or G3"


def dst_window(
    df: pd.DataFrame, start: pd.Timestamp = DST_START, end: pd.Timestamp = DST_END
) -> DstWindow:
    ts = df[schema.TIMESTAMP_PARSED_COLUMN]
    previous = ts.shift(1)
    inside = (ts >= start) & (ts <= end)
    seconds = (ts - previous).dt.total_seconds()
    long = inside & (seconds > DST_STEP_S)
    window = seconds[inside].dropna()
    return DstWindow(
        rows=int(inside.sum()),
        largest_step_s=float(window.max()) if len(window) else None,
        long_steps=pd.DataFrame(
            {"previous": previous[long], "timestamp": ts[long], "seconds": seconds[long]}
        ).reset_index(drop=True),
    )


def ids(df: pd.DataFrame, machine_id: str = events.DEFAULT_MACHINE_ID) -> Ids:
    literals = df[schema.TIMESTAMP_COLUMN].astype(str).tolist()
    computed = [events.event_id(machine_id, literal) for literal in literals]
    return Ids(
        rows=len(computed),
        distinct=len(set(computed)),
        first_timestamp=literals[0],
        first_id=computed[0],
        last_timestamp=literals[-1],
        last_id=computed[-1],
    )


def measure(df: pd.DataFrame) -> IdentityMeasurement:
    """All ADR-0004 checks. `event_id` needs every literal to be canonical, so that runs last."""
    literal_groups = same_timestamp_groups(df, schema.TIMESTAMP_COLUMN)
    return IdentityMeasurement(
        literal=literal_format(df),
        ordering=ordering(df),
        literal_groups=literal_groups,
        parsed_groups=same_timestamp_groups(df, schema.TIMESTAMP_PARSED_COLUMN),
        case=classify(literal_groups),
        dst=dst_window(df),
        ids=ids(df),
    )


def _groups_section(title: str, groups: Groups) -> str:
    summary = f"{title}: **{num(groups.count)}** groups, largest {num(groups.largest)} rows."
    if groups.count == 0:
        return summary
    rows = [
        [str(r["key"]), num(r["rows"]), num(r["identical"]), num(r["adjacent"])]
        for r in records(groups.details)
    ]
    return summary + "\n\n" + table(["timestamp", "rows", "identical values", "adjacent"], rows)


def _dst_section(dst: DstWindow) -> str:
    largest = "-" if dst.largest_step_s is None else f"{num(dst.largest_step_s)} s"
    text = (
        f"Rows from {DST_START} to {DST_END}: **{num(dst.rows)}**; largest step into a row in "
        f"that window: **{largest}**."
    )
    if dst.long_steps.empty:
        return text + f" No step longer than {num(DST_STEP_S)} s."
    rows = [
        [str(r["previous"]), str(r["timestamp"]), num(r["seconds"])]
        for r in records(dst.long_steps)
    ]
    return text + "\n\n" + table(["previous row", "row", "seconds"], rows)


def render_identity_report(m: IdentityMeasurement, *, source: str, csv_sha256: str | None) -> str:
    o, i = m.ordering, m.ids
    step_rows = [[num(r["step"]), num(r["count"])] for r in records(o.index_steps)]
    sections = [
        "# MetroPT-3 event identity evidence",
        f"> Generated by `{COMMAND}`. Do not edit by hand; rerun the command instead.",
        f"- Source: `{source}`\n- CSV SHA-256: `{csv_sha256 or 'unknown (no manifest)'}`",
        "Measurements required by [ADR-0004](../adr/0004-event-identity.md), over every row.",
        "## Case",
        f"Measured case: **{m.case}**.",
        "## Timestamp literals",
        table(
            ["format", "rows"],
            [
                ["`YYYY-MM-DD HH:MM:SS` exactly", num(m.literal.matching)],
                ["anything else", num(m.literal.not_matching)],
            ],
        ),
        "## Ordering",
        table(
            ["check", "result"],
            [
                ["`timestamp_parsed` non-decreasing", num(o.timestamp_monotonic)],
                ["`index` non-decreasing", num(o.index_monotonic)],
                ["steps where time goes backwards", num(o.backwards_time_steps)],
            ],
        ),
        "Most common `index` steps:",
        table(["step", "count"], step_rows),
        "## Same-timestamp groups",
        _groups_section("On the literal string", m.literal_groups),
        _groups_section("On the parsed timestamp", m.parsed_groups),
        "## Daylight-saving date",
        "2020-03-29 is the EU daylight-saving change (01:00 UTC). A missing hour here would hint "
        "that the source clock is local time.",
        _dst_section(m.dst),
        "## Event IDs",
        f"`event_id` computed for machine `{events.DEFAULT_MACHINE_ID}` over every row.",
        table(
            ["rows", "distinct IDs"],
            [[num(i.rows), num(i.distinct)]],
        ),
        table(
            ["row", "source timestamp", "event_id"],
            [
                ["first", i.first_timestamp, f"`{i.first_id}`"],
                ["last", i.last_timestamp, f"`{i.last_id}`"],
            ],
        ),
    ]
    return "\n\n".join(sections) + "\n"

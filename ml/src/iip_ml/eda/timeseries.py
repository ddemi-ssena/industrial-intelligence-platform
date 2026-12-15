"""Pure time-series and failure-window analysis. Observations only: no labels are derived here."""

from dataclasses import dataclass

import pandas as pd
from iip_dataset import schema

_TS = schema.TIMESTAMP_PARSED_COLUMN
GAP_THRESHOLD = pd.Timedelta(hours=1)
NOMINAL_STEP_S = 10.0


@dataclass(frozen=True)
class LabelShare:
    inside_rows: int
    outside_rows: int
    inside_percent: float


def hourly(df: pd.DataFrame) -> pd.DataFrame:
    """Hourly mean of every sensor; for 0/1 digital signals the mean is the active share.

    Hours without rows stay NaN so gaps remain visible.
    """
    return df.set_index(_TS)[list(schema.SENSOR_COLUMNS)].resample("1h").mean()


def correlations(df: pd.DataFrame) -> pd.DataFrame:
    return df[list(schema.SENSOR_COLUMNS)].corr(method="pearson")


def _inside(ts: pd.Series, start: pd.Timestamp, end: pd.Timestamp) -> pd.Series:
    return (ts >= start) & (ts <= end)


def _windows(intervals: pd.DataFrame) -> list[tuple[int, pd.Timestamp, pd.Timestamp]]:
    return [
        (int(row), pd.Timestamp(start), pd.Timestamp(end))
        for row, start, end in zip(
            intervals["row"].tolist(),
            intervals["start"].tolist(),
            intervals["end"].tolist(),
            strict=True,
        )
    ]


def _inside_any(df: pd.DataFrame, intervals: pd.DataFrame) -> pd.Series:
    mask = pd.Series(False, index=df.index)
    for _, start, end in _windows(intervals):
        mask |= _inside(df[_TS], start, end)
    return mask


def _gaps(df: pd.DataFrame) -> pd.DataFrame:
    ts = df[_TS]
    prev = ts.shift(1)
    long = (ts - prev) > GAP_THRESHOLD
    return pd.DataFrame({"start": prev[long], "end": ts[long]})


def window_coverage(
    df: pd.DataFrame, intervals: pd.DataFrame, step_s: float = NOMINAL_STEP_S
) -> pd.DataFrame:
    """Rows logged inside each failure window versus rows expected at the nominal step."""
    gaps = _gaps(df)
    records = []
    for row, start, end in _windows(intervals):
        duration_s = (end - start).total_seconds()
        rows = int(_inside(df[_TS], start, end).sum())
        expected = duration_s / step_s
        overlapping = gaps[(gaps["start"] < end) & (gaps["end"] > start)]
        longest = (overlapping["end"] - overlapping["start"]).max() if len(overlapping) else None
        records.append(
            {
                "row": row,
                "start": start,
                "end": end,
                "duration_h": duration_s / 3600,
                "rows": rows,
                "expected_rows": expected,
                "coverage_pct": 100.0 * rows / expected if expected else 0.0,
                "longest_gap_h": longest.total_seconds() / 3600 if longest is not None else 0.0,
            }
        )
    return pd.DataFrame(records)


def window_summaries(df: pd.DataFrame, intervals: pd.DataFrame) -> pd.DataFrame:
    """Median of each analog sensor and active share (%) of each digital sensor.

    One column per failure row (`row <n>`) plus `outside` for every row in no window.
    """
    columns: dict[str, pd.Series] = {"outside": _summary(df[~_inside_any(df, intervals)])}
    for row, start, end in _windows(intervals):
        columns[f"row {row}"] = _summary(df[_inside(df[_TS], start, end)])
    result = pd.DataFrame(columns)
    result.insert(
        0,
        "statistic",
        ["median" if s in schema.ANALOG_SENSORS else "active %" for s in result.index],
    )
    return result.rename_axis("sensor").reset_index()


def _summary(rows: pd.DataFrame) -> pd.Series:
    analog = rows[list(schema.ANALOG_SENSORS)].median()
    digital = rows[list(schema.DIGITAL_SENSORS)].mean() * 100.0
    return pd.Series(pd.concat([analog, digital]))


def label_share(df: pd.DataFrame, intervals: pd.DataFrame) -> LabelShare:
    inside = int(_inside_any(df, intervals).sum())
    outside = len(df) - inside
    return LabelShare(inside, outside, 100.0 * inside / len(df) if len(df) else 0.0)

"""Pure profiling of the typed MetroPT-3 frame: observations only, no cleaning or verdicts."""

from dataclasses import dataclass

import pandas as pd
from iip_dataset import schema

_IDENTITY_COLUMNS = [schema.TIMESTAMP_COLUMN, *schema.SENSOR_COLUMNS]
_DELTA_QUANTILES = (0.01, 0.05, 0.5, 0.95, 0.99)
_TOP_GAPS = 10


@dataclass(frozen=True)
class Overview:
    rows: int
    columns: int
    start: pd.Timestamp | None
    end: pd.Timestamp | None
    memory_mb: float


@dataclass(frozen=True)
class Duplicates:
    identical_row_copies: int
    """Rows equal to an earlier row in every column except `index`."""
    rows_sharing_a_timestamp: int
    duplicated_timestamps: int
    """Distinct timestamps that occur more than once."""
    duplicated_index_values: int


@dataclass(frozen=True)
class Ordering:
    timestamp_monotonic: bool
    index_monotonic: bool
    backwards_time_steps: int
    index_steps: pd.DataFrame
    """Columns `step`, `count`: the most common differences between consecutive `index` values."""


@dataclass(frozen=True)
class Sampling:
    delta_quantiles_s: dict[float, float]
    modal_delta_s: float | None
    modal_share: float
    largest_gaps: pd.DataFrame
    """Columns `start`, `end`, `seconds`: the longest steps between consecutive rows."""


@dataclass(frozen=True)
class Profile:
    overview: Overview
    missing: pd.DataFrame
    duplicates: Duplicates
    ordering: Ordering
    sampling: Sampling
    analog_stats: pd.DataFrame
    digital_stats: pd.DataFrame
    outliers: pd.DataFrame


def _percent(part: int, whole: int) -> float:
    return 100.0 * part / whole if whole else 0.0


def overview(df: pd.DataFrame) -> Overview:
    ts = df[schema.TIMESTAMP_PARSED_COLUMN]
    return Overview(
        rows=len(df),
        columns=df.shape[1],
        start=ts.min() if len(df) else None,
        end=ts.max() if len(df) else None,
        memory_mb=float(df.memory_usage(deep=True).sum()) / 2**20,
    )


def missing_values(df: pd.DataFrame) -> pd.DataFrame:
    counts = df.isna().sum()
    return pd.DataFrame(
        {
            "column": counts.index,
            "missing": counts.to_numpy(dtype="int64"),
            "percent": [_percent(int(c), len(df)) for c in counts],
        }
    )


def duplicates(df: pd.DataFrame) -> Duplicates:
    ts = df[schema.TIMESTAMP_COLUMN]
    counts = ts.value_counts()
    return Duplicates(
        identical_row_copies=int(df.duplicated(subset=_IDENTITY_COLUMNS).sum()),
        rows_sharing_a_timestamp=int(ts.duplicated(keep=False).sum()),
        duplicated_timestamps=int((counts > 1).sum()),
        duplicated_index_values=int(df[schema.INDEX_COLUMN].duplicated().sum()),
    )


def ordering(df: pd.DataFrame) -> Ordering:
    ts = df[schema.TIMESTAMP_PARSED_COLUMN]
    index = df[schema.INDEX_COLUMN]
    steps = index.diff().dropna().astype("int64").value_counts().head(5)
    return Ordering(
        timestamp_monotonic=bool(ts.is_monotonic_increasing),
        index_monotonic=bool(index.is_monotonic_increasing),
        backwards_time_steps=int((ts.diff() < pd.Timedelta(0)).sum()),
        index_steps=pd.DataFrame({"step": steps.index, "count": steps.to_numpy()}),
    )


def sampling(df: pd.DataFrame) -> Sampling:
    ts = df[schema.TIMESTAMP_PARSED_COLUMN]
    delta_s = ts.diff().dt.total_seconds()
    valid = delta_s.dropna()
    if valid.empty:
        empty_gaps = pd.DataFrame({"start": [], "end": [], "seconds": []})
        return Sampling({}, None, 0.0, empty_gaps)

    modes = valid.value_counts()
    top = delta_s.nlargest(_TOP_GAPS)
    gaps = pd.DataFrame(
        {
            "start": ts.shift(1).loc[top.index].to_numpy(),
            "end": ts.loc[top.index].to_numpy(),
            "seconds": top.to_numpy(),
        }
    )
    return Sampling(
        delta_quantiles_s={q: float(valid.quantile(q)) for q in _DELTA_QUANTILES},
        modal_delta_s=float(modes.index[0]),
        modal_share=_percent(int(modes.iloc[0]), len(valid)),
        largest_gaps=gaps,
    )


def analog_stats(df: pd.DataFrame) -> pd.DataFrame:
    stats = df[list(schema.ANALOG_SENSORS)].describe().T
    return stats.rename_axis("sensor").reset_index()


def digital_stats(df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for column in schema.DIGITAL_SENSORS:
        values = df[column]
        ones = int((values == 1.0).sum())
        zeros = int((values == 0.0).sum())
        rows.append(
            {
                "sensor": column,
                "zeros": zeros,
                "ones": ones,
                "other": int(values.notna().sum()) - zeros - ones,
                "missing": int(values.isna().sum()),
                "share_on": _percent(ones, int(values.notna().sum())),
            }
        )
    return pd.DataFrame(rows)


def outliers(df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for column in schema.ANALOG_SENSORS:
        values = df[column].dropna()
        q1, q3 = float(values.quantile(0.25)), float(values.quantile(0.75))
        iqr = q3 - q1
        lower, upper = q1 - 1.5 * iqr, q3 + 1.5 * iqr
        outside = int(((values < lower) | (values > upper)).sum())
        rows.append(
            {
                "sensor": column,
                "lower": lower,
                "upper": upper,
                "outside_iqr": outside,
                "percent": _percent(outside, len(values)),
                "negative": int((values < 0).sum()),
            }
        )
    return pd.DataFrame(rows)


def profile(df: pd.DataFrame) -> Profile:
    return Profile(
        overview=overview(df),
        missing=missing_values(df),
        duplicates=duplicates(df),
        ordering=ordering(df),
        sampling=sampling(df),
        analog_stats=analog_stats(df),
        digital_stats=digital_stats(df),
        outliers=outliers(df),
    )

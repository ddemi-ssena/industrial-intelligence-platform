"""Static figures for the profile and time-series reports."""

from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd
from iip_dataset import schema
from matplotlib.axes import Axes
from matplotlib.figure import Figure

ANALOG_FIGURE = "analog_distributions.png"
DIGITAL_FIGURE = "digital_on_share.png"
TIMESERIES_FIGURE = "timeseries_analog.png"
CORRELATION_FIGURE = "correlation.png"
WINDOW_MARGIN = pd.Timedelta(days=2)
_GAP = pd.Timedelta(hours=1)
_WINDOW_COLOR = "#d9534f"
_DPI = 100


def _label(column: str) -> str:
    unit = schema.SENSOR_INFO[column].unit
    return f"{column} ({unit})" if unit else column


def write_analog_distributions(df: pd.DataFrame, path: Path) -> None:
    columns = list(schema.ANALOG_SENSORS)
    fig, axes = plt.subplots(3, 3, figsize=(12, 9), layout="constrained")
    flat = axes.ravel()
    for ax, column in zip(flat, columns, strict=False):
        ax.hist(df[column].dropna(), bins=100, color="#3b6ea5")
        ax.set_yscale("log")
        ax.set_xlabel(_label(column))
        ax.set_ylabel("rows (log)")
    for ax in flat[len(columns) :]:
        ax.set_visible(False)
    fig.suptitle("Analog sensor distributions")
    _save(fig, path)


def write_digital_on_share(df: pd.DataFrame, path: Path) -> None:
    columns = list(schema.DIGITAL_SENSORS)
    shares = [100.0 * float((df[c] == 1.0).mean()) for c in columns]
    fig, ax = plt.subplots(figsize=(9, 4.5), layout="constrained")
    ax.bar(columns, shares, color="#3b6ea5")
    ax.set_ylabel("rows with value 1.0 (%)")
    ax.set_ylim(0, 100)
    ax.tick_params(axis="x", rotation=30)
    ax.set_title("Digital signals: share of rows active")
    _save(fig, path)


def failure_window_figure(row: int) -> str:
    return f"failure_window_{row}.png"


def _shade(ax: Axes, intervals: pd.DataFrame) -> None:
    for start, end in zip(intervals["start"].tolist(), intervals["end"].tolist(), strict=True):
        ax.axvspan(start, end, color=_WINDOW_COLOR, alpha=0.25, linewidth=0)


def _analog_panels(frame: pd.DataFrame, intervals: pd.DataFrame, title: str, path: Path) -> None:
    columns = list(schema.ANALOG_SENSORS)
    fig, axes = plt.subplots(len(columns), 1, figsize=(13, 2 * len(columns)), sharex=True)
    for ax, column in zip(axes, columns, strict=True):
        ax.plot(frame.index, frame[column], linewidth=0.6, color="#3b6ea5")
        _shade(ax, intervals)
        ax.set_ylabel(_label(column), fontsize=8)
    axes[0].set_title(title)
    fig.tight_layout()
    _save(fig, path)


def write_timeseries_analog(hourly: pd.DataFrame, intervals: pd.DataFrame, path: Path) -> None:
    """Hourly means over the whole period; NaN hours break the lines so gaps stay visible."""
    _analog_panels(
        hourly,
        intervals,
        "Analog sensors, hourly mean (shaded: documented failure windows)",
        path,
    )


def _with_gap_breaks(rows: pd.DataFrame) -> pd.DataFrame:
    """Index by time and insert a NaN row after each gap so lines do not bridge it."""
    frame = rows.set_index(schema.TIMESTAMP_PARSED_COLUMN)[list(schema.ANALOG_SENSORS)]
    times = frame.index.to_series()
    breaks = pd.DatetimeIndex(times[times.diff() > _GAP].index) - pd.Timedelta(seconds=1)
    filler = pd.DataFrame(index=breaks, columns=frame.columns, dtype="float64")
    return pd.concat([frame, filler]).sort_index()


def write_failure_window(
    df: pd.DataFrame, interval: pd.DataFrame, path: Path, margin: pd.Timedelta = WINDOW_MARGIN
) -> None:
    """Full-resolution analog sensors around one failure window (a one-row interval table)."""
    start = pd.Timestamp(interval["start"].iloc[0])
    end = pd.Timestamp(interval["end"].iloc[0])
    ts = df[schema.TIMESTAMP_PARSED_COLUMN]
    rows = df[(ts >= start - margin) & (ts <= end + margin)]
    row = int(interval["row"].iloc[0])
    _analog_panels(
        _with_gap_breaks(rows),
        interval,
        f"Failure row {row}: {start} to {end} (shaded), with {margin.days} days either side",
        path,
    )


def write_correlation(corr: pd.DataFrame, path: Path) -> None:
    labels = list(corr.columns)
    fig, ax = plt.subplots(figsize=(10, 8.5), layout="constrained")
    image = ax.imshow(corr.to_numpy(), cmap="RdBu_r", vmin=-1, vmax=1)
    ax.set_xticks(range(len(labels)), labels, rotation=60, ha="right", fontsize=8)
    ax.set_yticks(range(len(labels)), labels, fontsize=8)
    for i, row in enumerate(corr.to_numpy()):
        for j, value in enumerate(row):
            ax.text(j, i, f"{value:.2f}", ha="center", va="center", fontsize=6)
    fig.colorbar(image, ax=ax, label="Pearson r")
    ax.set_title("Sensor correlation (Pearson)")
    _save(fig, path)


def _save(fig: Figure, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        fig.savefig(path, dpi=_DPI, metadata={"Software": None})
    finally:
        plt.close(fig)

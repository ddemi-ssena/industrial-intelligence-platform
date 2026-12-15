"""Static distribution figures for the profile report."""

from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd
from iip_dataset import schema
from matplotlib.figure import Figure

ANALOG_FIGURE = "analog_distributions.png"
DIGITAL_FIGURE = "digital_on_share.png"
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


def _save(fig: Figure, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        fig.savefig(path, dpi=_DPI, metadata={"Software": None})
    finally:
        plt.close(fig)

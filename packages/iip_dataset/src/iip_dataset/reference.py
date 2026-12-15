"""Versioned reference data under `data/reference/`."""

from pathlib import Path

import pandas as pd

from iip_dataset.errors import SchemaError
from iip_dataset.schema import TIMESTAMP_FORMAT

FAILURE_INTERVAL_COLUMNS = ("row", "source_nr", "start", "end", "failure", "severity", "report")


def load_failure_intervals(path: Path) -> pd.DataFrame:
    """Load the failure table transcribed from the dataset PDF.

    `start`/`end` become naive datetimes on the same clock as the sensor timestamps (an
    assumption the data cannot confirm). Text cells, including an empty `report`, stay as given.
    """
    try:
        df = pd.read_csv(path, dtype=str, keep_default_na=False)
    except (OSError, ValueError) as exc:
        raise SchemaError(f"cannot read {path.name}: {exc}") from exc
    if tuple(df.columns) != FAILURE_INTERVAL_COLUMNS:
        raise SchemaError(
            f"unexpected columns in {path.name}: {list(df.columns)}, "
            f"expected {list(FAILURE_INTERVAL_COLUMNS)}"
        )
    try:
        df["row"] = df["row"].astype("int64")
        for column in ("start", "end"):
            df[column] = pd.to_datetime(df[column], format=TIMESTAMP_FORMAT).astype(
                "datetime64[ns]"
            )
    except ValueError as exc:
        raise SchemaError(f"invalid value in {path.name}: {exc}") from exc
    bad = df.loc[df["end"] <= df["start"], "row"].tolist()
    if bad:
        raise SchemaError(f"{path.name}: end is not after start for rows {bad}")
    return df

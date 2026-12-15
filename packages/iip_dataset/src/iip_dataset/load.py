"""Typed loading of the raw CSV and its Parquet copy. No cleaning, sorting, or dedup."""

import csv
from pathlib import Path

import pandas as pd

from iip_dataset import schema
from iip_dataset.errors import SchemaError

_COLUMN_NAMES = list(schema.CSV_DTYPES)


def _check_header(path: Path) -> None:
    with path.open(encoding="utf-8", newline="") as f:
        header = tuple(next(csv.reader(f), ()))
    if header == schema.CSV_HEADER:
        return
    missing = [c for c in schema.CSV_HEADER if c not in header]
    unexpected = [c for c in header if c not in schema.CSV_HEADER]
    raise SchemaError(
        f"unexpected CSV header in {path.name}: missing={missing}, unexpected={unexpected}, "
        f"expected order={list(schema.CSV_HEADER)}"
    )


def load_raw_csv(path: Path) -> pd.DataFrame:
    """Load the CSV with contract dtypes, in file order.

    `timestamp` stays the literal source string (event identity depends on it);
    `timestamp_parsed` is a naive datetime because the source states no timezone.
    """
    _check_header(path)
    try:
        df = pd.read_csv(path, header=0, names=_COLUMN_NAMES, dtype=schema.CSV_DTYPES)
        parsed = pd.to_datetime(df[schema.TIMESTAMP_COLUMN], format=schema.TIMESTAMP_FORMAT)
    except ValueError as exc:
        raise SchemaError(f"cannot load {path.name} with the column contract: {exc}") from exc
    df.insert(2, schema.TIMESTAMP_PARSED_COLUMN, parsed.astype("datetime64[ns]"))
    return df


def write_parquet(df: pd.DataFrame, path: Path) -> None:
    """Write atomically so an interrupted run never leaves a truncated Parquet file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".part")
    try:
        df.to_parquet(tmp, index=False)
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)


def load_parquet(path: Path, columns: list[str] | None = None) -> pd.DataFrame:
    return pd.read_parquet(path, columns=columns)

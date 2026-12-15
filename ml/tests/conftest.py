from collections.abc import Callable
from typing import Any

import pandas as pd
import pytest
from iip_dataset import schema

Row = tuple[int, str, dict[str, Any]]
FrameFactory = Callable[[list[Row]], pd.DataFrame]


def _build_frame(rows: list[Row]) -> pd.DataFrame:
    """Frame shaped like `load_raw_csv` output; sensors default to 1.0 unless overridden."""
    records = []
    for index, ts, overrides in rows:
        record: dict[str, Any] = {"index": index, "timestamp": ts}
        record.update(dict.fromkeys(schema.SENSOR_COLUMNS, 1.0))
        record.update(overrides)
        records.append(record)
    df = pd.DataFrame(records)
    parsed = pd.to_datetime(df["timestamp"], format=schema.TIMESTAMP_FORMAT)
    df.insert(2, "timestamp_parsed", parsed.astype("datetime64[ns]"))
    return df


@pytest.fixture
def make_frame() -> FrameFactory:
    return _build_frame


@pytest.fixture
def regular() -> pd.DataFrame:
    """Four rows, 10 s apart, index stepping by 10, no gaps or duplicates."""
    return _build_frame([(i * 10, f"2020-02-01 00:00:{i * 10:02d}", {}) for i in range(4)])

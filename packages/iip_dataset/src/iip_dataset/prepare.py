"""End-to-end preparation: pinned raw CSV, then its typed Parquet copy."""

from dataclasses import dataclass
from pathlib import Path

from iip_dataset import download, load, schema

PARQUET_NAME = "metropt3.parquet"


@dataclass(frozen=True)
class PrepareResult:
    raw: download.RawCsvResult
    parquet_path: Path
    parquet_written: bool
    rows: int


def prepare_dataset(
    raw_dir: Path,
    manifest_path: Path,
    *,
    accept_new: bool = False,
    opener: download.Opener = download.default_opener,
) -> PrepareResult:
    """Each stage is skipped when its output already exists and is current."""
    raw = download.ensure_raw_csv(raw_dir, manifest_path, accept_new=accept_new, opener=opener)
    parquet_path = raw_dir / PARQUET_NAME

    parquet_current = (
        not raw.downloaded
        and parquet_path.exists()
        and parquet_path.stat().st_mtime >= raw.csv_path.stat().st_mtime
    )
    if parquet_current:
        rows = len(load.load_parquet(parquet_path, columns=[schema.INDEX_COLUMN]))
        return PrepareResult(raw, parquet_path, parquet_written=False, rows=rows)

    df = load.load_raw_csv(raw.csv_path)
    load.write_parquet(df, parquet_path)
    return PrepareResult(raw, parquet_path, parquet_written=True, rows=len(df))

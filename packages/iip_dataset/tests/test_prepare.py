import io
import os
import zipfile
from pathlib import Path
from typing import BinaryIO

from iip_dataset import download, prepare

FIXTURE = Path(__file__).parent / "fixtures" / "metropt3_sample.csv"


class CountingOpener:
    def __init__(self) -> None:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as archive:
            archive.writestr(download.CSV_MEMBER, FIXTURE.read_bytes())
        self.payload = buf.getvalue()
        self.calls = 0

    def __call__(self, url: str) -> BinaryIO:
        self.calls += 1
        return io.BytesIO(self.payload)


def _paths(tmp_path: Path) -> tuple[Path, Path]:
    return tmp_path / "raw", tmp_path / "reference" / "dataset_manifest.json"


def test_first_run_downloads_pins_and_writes_parquet(tmp_path: Path) -> None:
    raw_dir, manifest_path = _paths(tmp_path)

    result = prepare.prepare_dataset(raw_dir, manifest_path, opener=CountingOpener())

    assert result.raw.downloaded and result.raw.manifest_written
    assert result.parquet_written
    assert result.rows == 5
    assert sorted(p.name for p in raw_dir.iterdir()) == ["metropt3.csv", "metropt3.parquet"]


def test_rerun_skips_every_stage(tmp_path: Path) -> None:
    raw_dir, manifest_path = _paths(tmp_path)
    opener = CountingOpener()
    prepare.prepare_dataset(raw_dir, manifest_path, opener=opener)

    result = prepare.prepare_dataset(raw_dir, manifest_path, opener=opener)

    assert opener.calls == 1
    assert not result.raw.downloaded
    assert not result.parquet_written
    assert result.rows == 5


def test_stale_parquet_is_rebuilt(tmp_path: Path) -> None:
    raw_dir, manifest_path = _paths(tmp_path)
    opener = CountingOpener()
    first = prepare.prepare_dataset(raw_dir, manifest_path, opener=opener)
    csv_mtime = first.raw.csv_path.stat().st_mtime
    os.utime(first.parquet_path, (csv_mtime - 60, csv_mtime - 60))

    result = prepare.prepare_dataset(raw_dir, manifest_path, opener=opener)

    assert opener.calls == 1
    assert result.parquet_written


def test_missing_parquet_is_rebuilt_without_download(tmp_path: Path) -> None:
    raw_dir, manifest_path = _paths(tmp_path)
    opener = CountingOpener()
    first = prepare.prepare_dataset(raw_dir, manifest_path, opener=opener)
    first.parquet_path.unlink()

    result = prepare.prepare_dataset(raw_dir, manifest_path, opener=opener)

    assert opener.calls == 1
    assert result.parquet_written

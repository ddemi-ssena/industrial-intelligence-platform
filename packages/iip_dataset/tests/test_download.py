import hashlib
import io
import json
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from typing import BinaryIO

import pytest
from iip_dataset import download
from iip_dataset.errors import ChecksumMismatchError, DatasetError, DownloadError

CSV_BYTES = b",timestamp,TP2\r\n0,2020-02-01 00:00:00,1.5\r\n"
CSV_SHA = hashlib.sha256(CSV_BYTES).hexdigest()
FIXED_NOW = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)


def _zip_bytes(members: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as archive:
        for name, data in members.items():
            archive.writestr(name, data)
    return buf.getvalue()


class FakeOpener:
    def __init__(self, payload: bytes | None = None, error: OSError | None = None) -> None:
        self.payload = payload
        self.error = error
        self.calls: list[str] = []

    def __call__(self, url: str) -> BinaryIO:
        self.calls.append(url)
        if self.error is not None:
            raise self.error
        assert self.payload is not None
        return io.BytesIO(self.payload)


def _archive_opener(csv: bytes = CSV_BYTES) -> FakeOpener:
    return FakeOpener(_zip_bytes({download.CSV_MEMBER: csv, "Data Description_Metro.pdf": b"%"}))


def _paths(tmp_path: Path) -> tuple[Path, Path]:
    return tmp_path / "raw", tmp_path / "reference" / "dataset_manifest.json"


def _pin(manifest_path: Path, sha: str) -> None:
    download.write_manifest(
        manifest_path,
        download.Manifest("metropt3", "u", download.CSV_MEMBER, sha, 1, "2026-01-01T00:00:00"),
    )


def _leftovers(raw_dir: Path) -> list[str]:
    return sorted(p.name for p in raw_dir.iterdir()) if raw_dir.exists() else []


def test_missing_manifest_pins_observed_checksum(tmp_path: Path) -> None:
    raw_dir, manifest_path = _paths(tmp_path)

    result = download.ensure_raw_csv(
        raw_dir, manifest_path, opener=_archive_opener(), now=lambda: FIXED_NOW
    )

    assert result.downloaded and result.manifest_written
    assert result.csv_path.read_bytes() == CSV_BYTES
    assert json.loads(manifest_path.read_text(encoding="utf-8")) == {
        "dataset": "metropt3",
        "source_url": download.SOURCE_URL,
        "csv_member": download.CSV_MEMBER,
        "csv_sha256": CSV_SHA,
        "csv_bytes": len(CSV_BYTES),
        "recorded_at": "2026-12-15T12:00:00+00:00",
    }
    assert _leftovers(raw_dir) == ["metropt3.csv"]


def test_matching_checksum_installs_csv_without_rewriting_manifest(tmp_path: Path) -> None:
    raw_dir, manifest_path = _paths(tmp_path)
    _pin(manifest_path, CSV_SHA)
    before = manifest_path.read_bytes()

    result = download.ensure_raw_csv(raw_dir, manifest_path, opener=_archive_opener())

    assert result.downloaded and not result.manifest_written
    assert result.sha256 == CSV_SHA
    assert manifest_path.read_bytes() == before


def test_valid_existing_csv_skips_download(tmp_path: Path) -> None:
    raw_dir, manifest_path = _paths(tmp_path)
    _pin(manifest_path, CSV_SHA)
    raw_dir.mkdir()
    (raw_dir / "metropt3.csv").write_bytes(CSV_BYTES)
    opener = _archive_opener()

    result = download.ensure_raw_csv(raw_dir, manifest_path, opener=opener)

    assert not result.downloaded
    assert opener.calls == []


def test_checksum_mismatch_refuses_and_leaves_no_csv(tmp_path: Path) -> None:
    raw_dir, manifest_path = _paths(tmp_path)
    _pin(manifest_path, "0" * 64)

    with pytest.raises(ChecksumMismatchError) as excinfo:
        download.ensure_raw_csv(raw_dir, manifest_path, opener=_archive_opener())

    assert excinfo.value.expected == "0" * 64
    assert excinfo.value.actual == CSV_SHA
    assert _leftovers(raw_dir) == []


def test_corrupted_existing_csv_is_redownloaded(tmp_path: Path) -> None:
    raw_dir, manifest_path = _paths(tmp_path)
    _pin(manifest_path, CSV_SHA)
    raw_dir.mkdir()
    (raw_dir / "metropt3.csv").write_bytes(b"truncated")

    result = download.ensure_raw_csv(raw_dir, manifest_path, opener=_archive_opener())

    assert result.downloaded
    assert result.csv_path.read_bytes() == CSV_BYTES


def test_accept_new_replaces_the_pin(tmp_path: Path) -> None:
    raw_dir, manifest_path = _paths(tmp_path)
    _pin(manifest_path, "0" * 64)

    result = download.ensure_raw_csv(
        raw_dir, manifest_path, accept_new=True, opener=_archive_opener()
    )

    assert result.manifest_written
    assert json.loads(manifest_path.read_text(encoding="utf-8"))["csv_sha256"] == CSV_SHA


def test_fetch_failure_raises_and_leaves_no_partial_file(tmp_path: Path) -> None:
    raw_dir, manifest_path = _paths(tmp_path)

    with pytest.raises(DownloadError, match="connection refused"):
        download.ensure_raw_csv(
            raw_dir, manifest_path, opener=FakeOpener(error=OSError("connection refused"))
        )

    assert _leftovers(raw_dir) == []
    assert not manifest_path.exists()


def test_archive_without_expected_member_is_rejected(tmp_path: Path) -> None:
    raw_dir, manifest_path = _paths(tmp_path)
    opener = FakeOpener(_zip_bytes({"../evil.csv": CSV_BYTES}))

    with pytest.raises(DatasetError, match="not found"):
        download.ensure_raw_csv(raw_dir, manifest_path, opener=opener)

    assert _leftovers(raw_dir) == []
    assert not (tmp_path / "evil.csv").exists()


def test_malformed_manifest_is_reported(tmp_path: Path) -> None:
    manifest_path = tmp_path / "dataset_manifest.json"
    manifest_path.write_text("{not json", encoding="utf-8")

    with pytest.raises(DatasetError, match="malformed manifest"):
        download.read_manifest(manifest_path)

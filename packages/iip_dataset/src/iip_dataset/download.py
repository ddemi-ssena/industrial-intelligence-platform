"""Download MetroPT-3 from UCI and pin the extracted CSV by SHA-256 (ADR-0004, rule 1)."""

import hashlib
import json
import shutil
import ssl
import urllib.request
import zipfile
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import BinaryIO

import truststore

from iip_dataset.errors import ChecksumMismatchError, DatasetError, DownloadError

DATASET_NAME = "metropt3"
SOURCE_URL = "https://archive.ics.uci.edu/static/public/791/metropt+3+dataset.zip"
CSV_MEMBER = "MetroPT3(AirCompressor).csv"
RAW_CSV_NAME = "metropt3.csv"
DOWNLOAD_TIMEOUT_SECONDS = 60
_CHUNK_BYTES = 1 << 20

Opener = Callable[[str], BinaryIO]


def default_opener(url: str) -> BinaryIO:
    # The OS verifier, not OpenSSL's own chain building: a stale expired cross-signed
    # intermediate in the Windows CA store otherwise fails verification for UCI.
    context = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    response: BinaryIO = urllib.request.urlopen(
        url, timeout=DOWNLOAD_TIMEOUT_SECONDS, context=context
    )
    return response


@dataclass(frozen=True)
class Manifest:
    dataset: str
    source_url: str
    csv_member: str
    csv_sha256: str
    csv_bytes: int
    recorded_at: str


@dataclass(frozen=True)
class RawCsvResult:
    csv_path: Path
    sha256: str
    downloaded: bool
    manifest_written: bool


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(_CHUNK_BYTES):
            digest.update(chunk)
    return digest.hexdigest()


def read_manifest(path: Path) -> Manifest | None:
    if not path.exists():
        return None
    try:
        return Manifest(**json.loads(path.read_text(encoding="utf-8")))
    except (json.JSONDecodeError, TypeError) as exc:
        raise DatasetError(f"malformed manifest {path}: {exc}") from exc


def write_manifest(path: Path, manifest: Manifest) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".part")
    tmp.write_text(json.dumps(asdict(manifest), indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def fetch(url: str, dest: Path, opener: Opener = default_opener) -> None:
    """Stream `url` to `dest`; a failed download leaves no file behind."""
    tmp = dest.with_name(dest.name + ".part")
    try:
        with opener(url) as response, tmp.open("wb") as out:
            shutil.copyfileobj(response, out, _CHUNK_BYTES)
    except OSError as exc:
        tmp.unlink(missing_ok=True)
        raise DownloadError(f"download of {url} failed: {exc}") from exc
    tmp.replace(dest)


def extract_member(zip_path: Path, member: str, dest: Path) -> None:
    """Extract exactly one named member (never `extractall`, so no path traversal)."""
    with zipfile.ZipFile(zip_path) as archive:
        if member not in archive.namelist():
            raise DatasetError(f"{member!r} not found in {zip_path.name}")
        with archive.open(member) as src, dest.open("wb") as out:
            shutil.copyfileobj(src, out, _CHUNK_BYTES)


def ensure_raw_csv(
    raw_dir: Path,
    manifest_path: Path,
    *,
    accept_new: bool = False,
    url: str = SOURCE_URL,
    opener: Opener = default_opener,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> RawCsvResult:
    """Make `raw_dir/metropt3.csv` exist and match the pinned checksum.

    Without a manifest, or with `accept_new`, the observed checksum becomes the pin.
    """
    manifest = None if accept_new else read_manifest(manifest_path)
    csv_path = raw_dir / RAW_CSV_NAME

    if manifest is not None and csv_path.exists():
        existing = sha256_file(csv_path)
        if existing == manifest.csv_sha256:
            return RawCsvResult(csv_path, existing, downloaded=False, manifest_written=False)

    raw_dir.mkdir(parents=True, exist_ok=True)
    zip_path = raw_dir / f"{DATASET_NAME}.zip"
    csv_tmp = csv_path.with_name(csv_path.name + ".part")
    try:
        fetch(url, zip_path, opener)
        extract_member(zip_path, CSV_MEMBER, csv_tmp)
        observed = sha256_file(csv_tmp)
        if manifest is not None and observed != manifest.csv_sha256:
            raise ChecksumMismatchError(expected=manifest.csv_sha256, actual=observed)
        if manifest is None:
            write_manifest(
                manifest_path,
                Manifest(
                    dataset=DATASET_NAME,
                    source_url=url,
                    csv_member=CSV_MEMBER,
                    csv_sha256=observed,
                    csv_bytes=csv_tmp.stat().st_size,
                    recorded_at=now().isoformat(timespec="seconds"),
                ),
            )
        csv_tmp.replace(csv_path)
    finally:
        zip_path.unlink(missing_ok=True)
        csv_tmp.unlink(missing_ok=True)

    return RawCsvResult(csv_path, observed, downloaded=True, manifest_written=manifest is None)

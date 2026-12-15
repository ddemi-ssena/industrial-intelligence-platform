"""Download MetroPT-3, verify it against the pinned checksum, and write a typed Parquet copy.

Usage: uv run python scripts/download_dataset.py [--accept-new]
"""

import argparse
import sys
from pathlib import Path

from iip_dataset.errors import DatasetError
from iip_dataset.prepare import prepare_dataset

REPO_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = REPO_ROOT / "data" / "raw"
MANIFEST_PATH = REPO_ROOT / "data" / "reference" / "dataset_manifest.json"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument(
        "--accept-new",
        action="store_true",
        help="re-download and pin whatever checksum UCI now serves (review the diff!)",
    )
    args = parser.parse_args(argv)

    try:
        result = prepare_dataset(RAW_DIR, MANIFEST_PATH, accept_new=args.accept_new)
    except DatasetError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    raw = result.raw
    print(f"csv      {raw.csv_path} ({'downloaded' if raw.downloaded else 'already present'})")
    print(f"sha256   {raw.sha256}")
    if raw.manifest_written:
        print(f"NOTICE   new checksum pinned in {MANIFEST_PATH}; review and commit it")
    print(f"parquet  {result.parquet_path} ({'written' if result.parquet_written else 'current'})")
    print(f"rows     {result.rows:,}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

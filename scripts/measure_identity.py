"""Measure the pinned MetroPT-3 file against ADR-0004 and write the event identity report.

Writes docs/reports/event-identity.md.
Usage: uv run python scripts/measure_identity.py
"""

import sys
from pathlib import Path

from iip_dataset.download import read_manifest
from iip_dataset.errors import DatasetError
from iip_dataset.load import load_parquet
from iip_dataset.prepare import PARQUET_NAME
from iip_ml.eda.identity import measure, render_identity_report

REPO_ROOT = Path(__file__).resolve().parents[1]
PARQUET_PATH = REPO_ROOT / "data" / "raw" / PARQUET_NAME
MANIFEST_PATH = REPO_ROOT / "data" / "reference" / "dataset_manifest.json"
REPORT_PATH = REPO_ROOT / "docs" / "reports" / "event-identity.md"


def main() -> int:
    if not PARQUET_PATH.exists():
        print(
            f"error: {PARQUET_PATH} not found; "
            "run `uv run python scripts/download_dataset.py` first",
            file=sys.stderr,
        )
        return 1
    try:
        manifest = read_manifest(MANIFEST_PATH)
    except DatasetError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    result = measure(load_parquet(PARQUET_PATH))
    text = render_identity_report(
        result,
        source=PARQUET_PATH.relative_to(REPO_ROOT).as_posix(),
        csv_sha256=manifest.csv_sha256 if manifest else None,
    )
    REPORT_PATH.write_text(text, encoding="utf-8", newline="\n")

    print(f"report   {REPORT_PATH}")
    print(f"case     {result.case}")
    print(f"ids      {result.ids.distinct:,} distinct of {result.ids.rows:,} rows")
    return 0


if __name__ == "__main__":
    sys.exit(main())

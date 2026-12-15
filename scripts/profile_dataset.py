"""Profile the typed MetroPT-3 Parquet and write the generated data profile report.

Usage: uv run python scripts/profile_dataset.py
"""

import sys
from pathlib import Path

from iip_dataset.download import read_manifest
from iip_dataset.errors import DatasetError
from iip_dataset.load import load_parquet
from iip_dataset.prepare import PARQUET_NAME
from iip_ml.eda import figures
from iip_ml.eda.profile import profile
from iip_ml.eda.report import render_report

REPO_ROOT = Path(__file__).resolve().parents[1]
PARQUET_PATH = REPO_ROOT / "data" / "raw" / PARQUET_NAME
MANIFEST_PATH = REPO_ROOT / "data" / "reference" / "dataset_manifest.json"
REPORTS_DIR = REPO_ROOT / "docs" / "reports"
REPORT_PATH = REPORTS_DIR / "data-profile.md"
FIGURES_DIR = REPORTS_DIR / "figures"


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

    df = load_parquet(PARQUET_PATH)
    result = profile(df)
    figures.write_analog_distributions(df, FIGURES_DIR / figures.ANALOG_FIGURE)
    figures.write_digital_on_share(df, FIGURES_DIR / figures.DIGITAL_FIGURE)
    text = render_report(
        result,
        source=PARQUET_PATH.relative_to(REPO_ROOT).as_posix(),
        csv_sha256=manifest.csv_sha256 if manifest else None,
        figures=[figures.ANALOG_FIGURE, figures.DIGITAL_FIGURE],
    )
    REPORT_PATH.write_text(text, encoding="utf-8", newline="\n")

    print(f"report   {REPORT_PATH}")
    print(f"figures  {FIGURES_DIR}")
    print(f"rows     {result.overview.rows:,}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

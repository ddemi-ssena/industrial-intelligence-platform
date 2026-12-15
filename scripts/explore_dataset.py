"""Analyse the MetroPT-3 time series against the documented failure records.

Writes docs/reports/eda-timeseries.md and its figures.
Usage: uv run python scripts/explore_dataset.py
"""

import sys
from pathlib import Path

from iip_dataset.download import read_manifest
from iip_dataset.errors import DatasetError
from iip_dataset.load import load_parquet
from iip_dataset.prepare import PARQUET_NAME
from iip_dataset.reference import load_failure_intervals
from iip_ml.eda import figures, timeseries
from iip_ml.eda.timeseries_report import TimeseriesAnalysis, render_timeseries_report

REPO_ROOT = Path(__file__).resolve().parents[1]
PARQUET_PATH = REPO_ROOT / "data" / "raw" / PARQUET_NAME
REFERENCE_DIR = REPO_ROOT / "data" / "reference"
MANIFEST_PATH = REFERENCE_DIR / "dataset_manifest.json"
INTERVALS_PATH = REFERENCE_DIR / "failure_intervals.csv"
REPORTS_DIR = REPO_ROOT / "docs" / "reports"
REPORT_PATH = REPORTS_DIR / "eda-timeseries.md"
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
        intervals = load_failure_intervals(INTERVALS_PATH)
    except (DatasetError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    df = load_parquet(PARQUET_PATH)
    analysis = TimeseriesAnalysis(
        intervals=intervals,
        coverage=timeseries.window_coverage(df, intervals),
        labels=timeseries.label_share(df, intervals),
        summaries=timeseries.window_summaries(df, intervals),
        correlations=timeseries.correlations(df),
    )

    names = [figures.TIMESERIES_FIGURE]
    figures.write_timeseries_analog(
        timeseries.hourly(df), intervals, FIGURES_DIR / figures.TIMESERIES_FIGURE
    )
    for i in range(len(intervals)):
        interval = intervals.iloc[[i]]
        name = figures.failure_window_figure(int(interval["row"].iloc[0]))
        figures.write_failure_window(df, interval, FIGURES_DIR / name)
        names.append(name)
    figures.write_correlation(analysis.correlations, FIGURES_DIR / figures.CORRELATION_FIGURE)
    names.append(figures.CORRELATION_FIGURE)

    text = render_timeseries_report(
        analysis,
        source=PARQUET_PATH.relative_to(REPO_ROOT).as_posix(),
        reference=INTERVALS_PATH.relative_to(REPO_ROOT).as_posix(),
        csv_sha256=manifest.csv_sha256 if manifest else None,
        figures=names,
    )
    REPORT_PATH.write_text(text, encoding="utf-8", newline="\n")

    print(f"report   {REPORT_PATH}")
    print(f"figures  {FIGURES_DIR}")
    print(f"inside   {analysis.labels.inside_rows:,} rows ({analysis.labels.inside_percent:.3f} %)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Evaluate the baseline, Isolation Forest and LOF against the failure periods (feature 18).

Reads data/processed/baseline_scores.parquet (scripts/baseline_detector.py),
data/processed/anomaly_scores.parquet (scripts/train_anomaly_models.py),
data/reference/failure_intervals.csv and the COMP column of data/raw/metropt3.parquet; writes
docs/reports/model-evaluation.md and two figures. Needs no MLflow server.

Usage: uv run python scripts/evaluate_models.py
"""

import sys
import time
from pathlib import Path

import pandas as pd
from iip_dataset.errors import DatasetError
from iip_dataset.load import load_parquet
from iip_dataset.prepare import PARQUET_NAME
from iip_dataset.reference import load_failure_intervals
from iip_ml import evaluation as ev
from iip_ml.baseline_report import FailureWindow
from iip_ml.evaluation_report import (
    DAILY_FIGURE,
    DISTRIBUTION_FIGURE,
    render_evaluation_report,
    write_daily_flags,
    write_score_distributions,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
PARQUET_PATH = REPO_ROOT / "data" / "raw" / PARQUET_NAME
INTERVALS_PATH = REPO_ROOT / "data" / "reference" / "failure_intervals.csv"
BASELINE_PATH = REPO_ROOT / "data" / "processed" / "baseline_scores.parquet"
ANOMALY_PATH = REPO_ROOT / "data" / "processed" / "anomaly_scores.parquet"
REPORTS_DIR = REPO_ROOT / "docs" / "reports"
REPORT_PATH = REPORTS_DIR / "model-evaluation.md"
FIGURES_DIR = REPORTS_DIR / "figures"

_PRODUCERS = {
    PARQUET_PATH: "uv run python scripts/download_dataset.py",
    BASELINE_PATH: "uv run python scripts/baseline_detector.py",
    ANOMALY_PATH: "uv run --env-file .env python scripts/train_anomaly_models.py",
}


def main() -> int:
    for path, command in _PRODUCERS.items():
        if not path.exists():
            print(f"error: {path} not found; run `{command}` first", file=sys.stderr)
            return 1
    started = time.perf_counter()
    try:
        intervals = load_failure_intervals(INTERVALS_PATH)
    except (DatasetError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    windows = [
        FailureWindow(int(row), start.to_pydatetime(), end.to_pydatetime())
        for row, start, end in intervals[["row", "start", "end"]].itertuples(index=False)
    ]
    try:
        readings = ev.align(
            pd.read_parquet(
                BASELINE_PATH, columns=["event_id", "timestamp", "split", "score", "flagged"]
            ),
            pd.read_parquet(
                ANOMALY_PATH, columns=["event_id", "model", "score", "status", "is_anomaly"]
            ),
            load_parquet(PARQUET_PATH, columns=["timestamp", "COMP"]),
        )
    except (ValueError, KeyError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    evaluation = ev.evaluate(readings, windows)

    write_daily_flags(readings, windows, FIGURES_DIR / DAILY_FIGURE)
    write_score_distributions(readings, FIGURES_DIR / DISTRIBUTION_FIGURE)
    REPORT_PATH.write_text(render_evaluation_report(evaluation), encoding="utf-8", newline="\n")
    print(f"report     {REPORT_PATH}")
    print(f"figures    {FIGURES_DIR / DAILY_FIGURE}, {FIGURES_DIR / DISTRIBUTION_FIGURE}")
    print(f"done in {time.perf_counter() - started:.0f} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())

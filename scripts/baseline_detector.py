"""Fit the statistical baseline detector and score every reading (feature 16).

Reads data/raw/metropt3.parquet and data/reference/failure_intervals.csv; writes
data/processed/baseline_scores.parquet and docs/reports/baseline.md.
Usage: uv run python scripts/baseline_detector.py
"""

import sys
from collections.abc import Iterator
from pathlib import Path

import pandas as pd
from iip_core.events import SENSOR_NAMES, SensorEvent, build_event
from iip_core.features import FEATURE_NAMES
from iip_dataset.errors import DatasetError
from iip_dataset.load import load_parquet
from iip_dataset.prepare import PARQUET_NAME
from iip_dataset.reference import load_failure_intervals
from iip_ml import baseline as bl
from iip_ml.baseline_report import FailureWindow, render_baseline_report, summarize

REPO_ROOT = Path(__file__).resolve().parents[1]
PARQUET_PATH = REPO_ROOT / "data" / "raw" / PARQUET_NAME
INTERVALS_PATH = REPO_ROOT / "data" / "reference" / "failure_intervals.csv"
SCORES_PATH = REPO_ROOT / "data" / "processed" / "baseline_scores.parquet"
REPORT_PATH = REPO_ROOT / "docs" / "reports" / "baseline.md"


def _events(df: pd.DataFrame) -> Iterator[SensorEvent]:
    for timestamp, *values in df.itertuples(index=False, name=None):
        try:
            yield build_event(timestamp, dict(zip(SENSOR_NAMES, values, strict=True)))
        except ValueError as exc:
            raise ValueError(f"invalid reading at {timestamp}: {exc}") from exc


def main() -> int:
    if not PARQUET_PATH.exists():
        print(
            f"error: {PARQUET_PATH} not found; "
            "run `uv run python scripts/download_dataset.py` first",
            file=sys.stderr,
        )
        return 1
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
        boundary = bl.split_boundary(w.start for w in windows)
        df = load_parquet(PARQUET_PATH, columns=["timestamp", *SENSOR_NAMES])
        df = df.sort_values("timestamp", kind="stable")
        matrix = bl.feature_matrix(_events(df))
        del df
        training = bl.is_training(matrix.timestamps, boundary)
        model = bl.fit_baseline(matrix.values, training)
        scores, top = bl.score(model, matrix.values)
    except ValueError as exc:  # also ChronologyError
        print(f"error: {exc}", file=sys.stderr)
        return 1
    flagged = bl.is_flagged(scores, model.threshold)

    names = pd.Series([None if i < 0 else FEATURE_NAMES[i] for i in top], dtype="string")
    out = pd.DataFrame(
        {
            "event_id": pd.Series(matrix.event_ids, dtype="string"),
            "timestamp": pd.to_datetime(matrix.timestamps).tz_localize("UTC"),
            "split": pd.Series(["train" if t else "holdout" for t in training], dtype="string"),
            "score": scores,
            "top_feature": names,
            "flagged": flagged,
        }
    )
    SCORES_PATH.parent.mkdir(parents=True, exist_ok=True)
    out.to_parquet(SCORES_PATH, index=False)

    summary = summarize(
        source=PARQUET_PATH.relative_to(REPO_ROOT).as_posix(),
        reference=INTERVALS_PATH.relative_to(REPO_ROOT).as_posix(),
        timestamps=matrix.timestamps,
        training=training,
        boundary=boundary,
        baseline=model,
        scores=scores,
        top=top,
        flagged=flagged,
        comp=matrix.values[:, FEATURE_NAMES.index("comp")],
        windows=windows,
    )
    REPORT_PATH.write_text(render_baseline_report(summary), encoding="utf-8", newline="\n")

    print(f"scores     {SCORES_PATH} ({len(out):,} rows)")
    print(f"report     {REPORT_PATH}")
    print(f"threshold  {model.threshold:.6g}")
    for rate in summary.rates[:2]:
        print(f"{rate.label:<14} {rate.flagged:,} / {rate.readings:,} flagged")
    return 0


if __name__ == "__main__":
    sys.exit(main())

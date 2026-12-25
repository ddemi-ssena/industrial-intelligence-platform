"""Train the Isolation Forest and LOF anomaly models and set the MLflow champion (feature 17b).

Reads data/raw/metropt3.parquet and data/reference/failure_intervals.csv; logs one run per model
to the MLflow server in MLFLOW_TRACKING_URI, registers both as versions of
`iip_anomaly_detector` and points `@champion` at the selected one; writes
data/processed/anomaly_scores.parquet and docs/reports/anomaly-models.md.

Usage: uv run --env-file .env python scripts/train_anomaly_models.py
"""

import io
import os
import subprocess
import sys
import time
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path

import pandas as pd
from iip_core.events import SENSOR_NAMES, SensorEvent, build_event
from iip_dataset.errors import DatasetError
from iip_dataset.load import load_parquet
from iip_dataset.prepare import PARQUET_NAME
from iip_dataset.reference import load_failure_intervals
from iip_ml import anomaly as an
from iip_ml import anomaly_tracking as tracking
from iip_ml import baseline as bl
from iip_ml.anomaly_model import SCORED
from iip_ml.anomaly_report import AnomalySummary, ModelResult, render_anomaly_report
from iip_ml.baseline_report import FailureWindow
from mlflow.exceptions import MlflowException

REPO_ROOT = Path(__file__).resolve().parents[1]
PARQUET_PATH = REPO_ROOT / "data" / "raw" / PARQUET_NAME
INTERVALS_PATH = REPO_ROOT / "data" / "reference" / "failure_intervals.csv"
SCORES_PATH = REPO_ROOT / "data" / "processed" / "anomaly_scores.parquet"
REPORT_PATH = REPO_ROOT / "docs" / "reports" / "anomaly-models.md"


def _events(df: pd.DataFrame) -> Iterator[SensorEvent]:
    for timestamp, *values in df.itertuples(index=False, name=None):
        try:
            yield build_event(timestamp, dict(zip(SENSOR_NAMES, values, strict=True)))
        except ValueError as exc:
            raise ValueError(f"invalid reading at {timestamp}: {exc}") from exc


def _commit() -> str:
    try:
        done = subprocess.run(
            ["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=True, cwd=REPO_ROOT
        )
    except (OSError, subprocess.CalledProcessError):
        return "unknown"
    return done.stdout.strip()


def main() -> int:
    # MLflow prints emoji when a run ends; a redirected Windows console uses a legacy code page.
    for stream in (sys.stdout, sys.stderr):
        if isinstance(stream, io.TextIOWrapper):
            stream.reconfigure(encoding="utf-8", errors="replace")
    if not os.environ.get("MLFLOW_TRACKING_URI"):
        print("error: MLFLOW_TRACKING_URI not set; run with `uv run --env-file .env`",
              file=sys.stderr)  # fmt: skip
        return 1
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
    windows = tuple(
        FailureWindow(int(row), start.to_pydatetime(), end.to_pydatetime())
        for row, start, end in intervals[["row", "start", "end"]].itertuples(index=False)
    )
    try:
        tracking.experiment_id(tracking.EXPERIMENT)  # fail before the long part
    except (MlflowException, ValueError, OSError) as exc:
        print(f"error: MLflow server: {exc}", file=sys.stderr)
        return 1

    started = time.perf_counter()
    try:
        boundary = bl.split_boundary(w.start for w in windows)
        df = load_parquet(PARQUET_PATH, columns=["timestamp", *SENSOR_NAMES])
        df = df.sort_values("timestamp", kind="stable")
        matrix = bl.feature_matrix(_events(df))
        del df
    except ValueError as exc:  # also ChronologyError
        print(f"error: {exc}", file=sys.stderr)
        return 1
    x, age = an.model_inputs(matrix.values)
    training = bl.is_training(matrix.timestamps, boundary)
    steady = age >= an.STEADY_SECONDS
    print(f"features   {len(matrix.event_ids):,} readings in {time.perf_counter() - started:.0f} s")

    commit = _commit()
    results: list[ModelResult] = []
    runs: dict[str, tracking.TrackedRun] = {}
    frames: list[pd.DataFrame] = []
    for family in an.FAMILIES:
        t0 = time.perf_counter()
        model, rows = an.fit_model(family, x, age, training)
        fit_seconds = time.perf_counter() - t0
        t0 = time.perf_counter()
        scores, flagged, status = model.evaluate(x, age)
        score_seconds = time.perf_counter() - t0
        scored = status == SCORED
        selection = an.selection_metrics(
            family, matrix.timestamps, training, flagged, status, windows
        )
        result = ModelResult(
            family=family,
            version="",
            training_rows=rows,
            threshold=model.threshold,
            train_scored=int((scored & training).sum()),
            train_flagged=int((flagged & training).sum()),
            holdout_scored=int((scored & ~training).sum()),
            holdout_flagged=int((flagged & ~training).sum()),
            selection=selection,
        )
        metrics = {
            "training_rows": float(rows),
            "threshold": model.threshold,
            "event_recall": selection.event_recall,
            "windows_detected": float(sum(selection.detected)),
            "clean_scored": float(selection.clean_scored),
            "clean_flagged": float(selection.clean_flagged),
            "train_flag_rate": result.train_flagged / max(result.train_scored, 1),
            "holdout_flag_rate": result.holdout_flagged / max(result.holdout_scored, 1),
            "fit_seconds": fit_seconds,
            "score_seconds": score_seconds,
        }
        if selection.clean_scored:
            metrics["false_positive_rate"] = selection.false_positive_rate
        params: dict[str, str | int | float] = {
            "family": family,
            **an.hyperparameters(family),
            "steady_seconds": an.STEADY_SECONDS,
            "quantile": an.QUANTILE,
            "split_boundary": boundary.isoformat(),
            "model_inputs": len(an.MODEL_INPUTS),
            "dropped_sensor": an.DROPPED_SENSOR,
        }
        try:
            run = tracking.log_model_run(
                model,
                experiment=tracking.EXPERIMENT,
                model_name=tracking.REGISTERED_MODEL,
                params=params,
                metrics=metrics,
                tags={"iip.feature": "17b", "git_commit": commit},
            )
        except (MlflowException, OSError) as exc:
            print(f"error: MLflow logging for {family}: {exc}", file=sys.stderr)
            return 1
        runs[family] = run
        results.append(replace(result, version=run.version))
        frames.append(
            pd.DataFrame(
                {
                    "event_id": pd.Series(matrix.event_ids, dtype="string"),
                    "timestamp": pd.to_datetime(matrix.timestamps).tz_localize("UTC"),
                    "model": pd.Series(family, index=range(len(scores)), dtype="string"),
                    "score": scores,
                    "status": pd.Series(status, dtype="string"),
                    "is_anomaly": flagged,
                }
            )
        )
        print(
            f"{family:<17} fit {fit_seconds:6.0f} s  score {score_seconds:6.0f} s  "
            f"recall {selection.event_recall:.2f}  fp {selection.clean_flagged:,}/"
            f"{selection.clean_scored:,}  version {run.version}"
        )

    champion = an.select_champion([r.selection for r in results])
    try:
        tracking.set_champion(tracking.REGISTERED_MODEL, runs[champion.family].version)
    except (MlflowException, OSError) as exc:
        print(f"error: MLflow alias: {exc}", file=sys.stderr)
        return 1

    SCORES_PATH.parent.mkdir(parents=True, exist_ok=True)
    pd.concat(frames, ignore_index=True).to_parquet(SCORES_PATH, index=False)
    summary = AnomalySummary(
        source=PARQUET_PATH.relative_to(REPO_ROOT).as_posix(),
        reference=INTERVALS_PATH.relative_to(REPO_ROOT).as_posix(),
        boundary=boundary,
        train_rows=int(training.sum()),
        train_steady=int((steady & training).sum()),
        holdout_rows=int((~training).sum()),
        holdout_steady=int((steady & ~training).sum()),
        windows=windows,
        results=tuple(results),
        champion=champion.family,
    )
    REPORT_PATH.write_text(render_anomaly_report(summary), encoding="utf-8", newline="\n")
    print(f"scores     {SCORES_PATH}")
    print(f"report     {REPORT_PATH}")
    print(
        f"champion   {champion.family} = {tracking.REGISTERED_MODEL} version "
        f"{runs[champion.family].version} ({time.perf_counter() - started:.0f} s total)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Markdown report for the anomaly models and the champion (docs/reports/anomaly-models.md).

Pure: the script gathers an `AnomalySummary` and this renders it. Timings go to MLflow and the
console, not the report, so retraining on the same readings changes only the registered
versions.
"""

from dataclasses import dataclass
from datetime import datetime

from iip_ml.anomaly import (
    DROPPED_SENSOR,
    MODEL_INPUTS,
    QUANTILE,
    STEADY_SECONDS,
    Selection,
    hyperparameters,
)
from iip_ml.anomaly_tracking import ALIAS, EXPERIMENT, REGISTERED_MODEL
from iip_ml.baseline import TRAIN_BUFFER
from iip_ml.baseline_report import FailureWindow
from iip_ml.eda.markdown import num, pct, table

FAMILY_NAMES = {"isolation_forest": "Isolation Forest", "lof": "Local Outlier Factor"}


@dataclass(frozen=True)
class ModelResult:
    family: str
    version: str
    training_rows: int
    threshold: float
    train_scored: int
    train_flagged: int
    holdout_scored: int
    holdout_flagged: int
    selection: Selection


@dataclass(frozen=True)
class AnomalySummary:
    source: str
    reference: str
    boundary: datetime
    train_rows: int
    train_steady: int
    holdout_rows: int
    holdout_steady: int
    windows: tuple[FailureWindow, ...]
    results: tuple[ModelResult, ...]
    champion: str


def _share(part: int, whole: int) -> str:
    return "-" if whole == 0 else pct(100.0 * part / whole)


def _when(value: datetime) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S")


def render_anomaly_report(summary: AnomalySummary) -> str:
    champion = next(r for r in summary.results if r.family == summary.champion)
    lines = [
        "# Anomaly models and champion",
        "",
        "> **Generated file.** Regenerate with "
        "`uv run --env-file .env python scripts/train_anomaly_models.py`.",
        "> Code: `ml/src/iip_ml/anomaly.py`, `anomaly_model.py`, `anomaly_tracking.py` "
        "(feature 17b).",
        "",
        "## Champion",
        "",
        f"**{FAMILY_NAMES[champion.family]}**, `models:/{REGISTERED_MODEL}@{ALIAS}` = version "
        f"{champion.version} (experiment `{EXPERIMENT}`).",
        "",
        "Rule: the higher event recall wins; on a tie, the lower false-positive rate; on a "
        "further tie, Isolation Forest. **The rule looks at the holdout's failure windows**, so "
        "the holdout is not untouched evaluation data any more; feature 18 reports on it with "
        "that caveat.",
        "",
        "## Data and split",
        "",
        f"Source: `{summary.source}`. Failure windows: `{summary.reference}`. The training "
        f"split ends {TRAIN_BUFFER.days} days before the earliest failure start (the "
        f"baseline's split): first holdout instant **{_when(summary.boundary)}**.",
        "",
        f"A reading is **steady** when its compressor state has held for at least "
        f"{STEADY_SECONDS:g} s (`comp_age_s`, `iip_core.features`), the longest feature "
        "window. Only steady readings are fitted on and can be flagged; the rest are "
        "`transition` and get no score.",
        "",
        table(
            ["split", "readings", "steady", "steady share"],
            [
                [
                    "training",
                    num(summary.train_rows),
                    num(summary.train_steady),
                    _share(summary.train_steady, summary.train_rows),
                ],
                [
                    "holdout",
                    num(summary.holdout_rows),
                    num(summary.holdout_steady),
                    _share(summary.holdout_steady, summary.holdout_rows),
                ],
            ],
        ),
        "",
        "## Inputs and models",
        "",
        f"{len(MODEL_INPUTS)} inputs: the lag, difference, rate and 60 s / 300 s window "
        f"features of every analog sensor except {DROPPED_SENSOR}, which duplicates TP3, plus "
        "the eight digital sensors. A `RobustScaler` fitted on steady training rows comes "
        "first. The score is `-score_samples`, so higher is more anomalous, and the threshold "
        f"is the {QUANTILE * 100:g}th percentile of the steady training scores.",
        "",
        table(
            ["model", "settings", "fitted on", "threshold"],
            [
                [
                    FAMILY_NAMES[r.family],
                    ", ".join(f"{k}={v}" for k, v in hyperparameters(r.family).items()),
                    f"{num(r.training_rows)} steady training readings"
                    + (" (every k-th row as the LOF reference set)" if r.family == "lof" else ""),
                    f"{r.threshold:.6g}",
                ]
                for r in summary.results
            ],
        ),
        "",
        "## Selection metrics",
        "",
        f"Event recall: windows with at least one flagged holdout reading inside them (end "
        f"inclusive). False-positive rate: flagged over scored holdout readings outside every "
        f"window and outside the {TRAIN_BUFFER.days} days before each window.",
        "",
        table(
            [
                "model",
                "version",
                *(f"window {w.row}" for w in summary.windows),
                "event recall",
                "false-positive rate",
                "training flag rate",
                "holdout flag rate",
            ],
            [
                [
                    FAMILY_NAMES[r.family]
                    + (" (champion)" if r.family == summary.champion else ""),
                    r.version,
                    *("detected" if d else "missed" for d in r.selection.detected),
                    _share(sum(r.selection.detected), len(r.selection.detected)),
                    _share(r.selection.clean_flagged, r.selection.clean_scored),
                    _share(r.train_flagged, r.train_scored),
                    _share(r.holdout_flagged, r.holdout_scored),
                ]
                for r in summary.results
            ],
        ),
        "",
        "Flag rates are over scored readings of each split.",
        "",
        "## Limits",
        "",
        "- Four failure windows decide the champion, so one window moves event recall by 25 "
        "points.",
        "- Transitions are never flagged. A fault that only shows while the compressor switches "
        "is invisible to these models.",
        "- Unlabelled look-alikes outside the windows (docs/reports/eda-report.md) count as "
        "false positives.",
        "- The full evaluation (distributions, consistency, the baseline comparison) is "
        "docs/reports/model-evaluation.md (feature 18).",
        "",
    ]
    return "\n".join(lines)

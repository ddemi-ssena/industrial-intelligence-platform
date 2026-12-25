"""Markdown report and figures for the model evaluation (docs/reports/model-evaluation.md).

`render_evaluation_report` is pure: the same `Evaluation` gives the same bytes. Conclusions are
templated from the numbers, never written by hand. The figure writers follow the EDA figure
conventions (`iip_ml.eda.figures`).
"""

from collections.abc import Callable, Sequence
from datetime import datetime
from pathlib import Path
from typing import Final

import matplotlib.pyplot as plt
import numpy as np

from iip_ml.anomaly import STEADY_SECONDS
from iip_ml.baseline import TRAIN_BUFFER
from iip_ml.baseline_report import FailureWindow
from iip_ml.eda.figures import _WINDOW_COLOR, _save
from iip_ml.eda.markdown import num, pct, table
from iip_ml.evaluation import (
    BASELINE,
    EPISODE_GAP,
    MODELS,
    QUANTILES,
    Evaluation,
    Readings,
    daily_rates,
    lead_text,
)

DAILY_FIGURE: Final = "evaluation_daily_flags.png"
DISTRIBUTION_FIGURE: Final = "evaluation_score_distributions.png"
NAMES: Final = {
    "baseline": "Baseline (robust z)",
    "isolation_forest": "Isolation Forest (champion)",
    "lof": "LOF",
}
_EPOCH: Final = datetime(1970, 1, 1)
_COLORS: Final = {"baseline": "#7f7f7f", "isolation_forest": "#3b6ea5", "lof": "#e08b2a"}


def _rate(value: float | None) -> str:
    return "undefined" if value is None else pct(100.0 * value)


def _float(value: float | None, digits: int = 3) -> str:
    return "undefined" if value is None else f"{value:.{digits}f}"


def _when(value: datetime) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S")


def _best(items: Sequence[tuple[str, float | None]], *, lowest: bool) -> str | None:
    defined = [(v, m) for m, v in items if v is not None]
    if not defined:
        return None
    pick: Callable[..., tuple[float, str]] = min if lowest else max
    return pick(defined)[1]


def conclusions(ev: Evaluation) -> list[str]:
    """Sentences driven by the numbers only."""
    fps = {fp.model: fp for fp in ev.false_positives}
    lines = []
    lowest = _best([(m, fps[m].clean.rate) for m in MODELS], lowest=True)
    if lowest is None:
        lines.append("No model scored a clean holdout reading, so no false-positive rate exists.")
    else:
        lines.append(
            f"{NAMES[lowest]} has the lowest clean false-positive rate, "
            f"{_rate(fps[lowest].clean.rate)} of scored readings "
            f"({num(fps[lowest].episodes)} alert episodes outside the windows)."
        )
    total = len(ev.windows)
    for model in MODELS:
        results = [w for w in ev.window_results if w.model == model]
        detected = sum(w.detected for w in results)
        leads = [w.lead_seconds for w in results if w.lead_seconds is not None]
        earliest = f"; earliest first flag {lead_text(min(leads))}" if leads else ""
        lines.append(f"{NAMES[model]} detected {detected} of {total} windows{earliest}.")
    return lines


def render_evaluation_report(ev: Evaluation, figures_dir: str = "figures") -> str:
    lines = [
        "# Model evaluation",
        "",
        "> **Generated file.** Regenerate with `uv run python scripts/evaluate_models.py`.",
        "> Code: `ml/src/iip_ml/evaluation.py`, `evaluation_report.py` (feature 18). Inputs: "
        "`data/processed/baseline_scores.parquet` (feature 16) and "
        "`data/processed/anomaly_scores.parquet` (feature 17b).",
        "",
        "## Read this first",
        "",
        "- **The champion was selected on these holdout windows** (docs/reports/"
        "anomaly-models.md). Its window numbers here are not an independent test.",
        f"- **Only {len(ev.windows)} documented events.** One window moves a detection count by "
        "a whole event; no significance test is meaningful at this size.",
        "- **Unlabelled look-alikes exist** outside the windows (docs/reports/eda-report.md), so "
        'some "false positives" may be real.',
        "- **Window edges are approximate**: they mark when a problem was recorded, not when the "
        "signal changed.",
        f"- **The ML models never flag a transition** (compressor state held for less than "
        f"{STEADY_SECONDS:g} s); the baseline does.",
        "",
        "## Data",
        "",
        table(
            ["split", "readings"],
            [
                ["training", num(ev.train_rows)],
                ["holdout", num(ev.holdout_rows)],
                ["holdout, steady", num(ev.holdout_steady)],
            ],
        ),
        "",
        "## Conclusions",
        "",
        *(f"- {line}" for line in conclusions(ev)),
        "",
        "## Anomaly distribution",
        "",
        f"![Daily holdout flag rate per model]({figures_dir}/{DAILY_FIGURE})",
        "",
        f"![Score distributions]({figures_dir}/{DISTRIBUTION_FIGURE})",
        "",
        "Score quantiles over scored readings (scores are not comparable across models):",
        "",
        table(
            ["model", "split", *(f"q{q * 100:g}" for q in QUANTILES)],
            [
                [
                    NAMES[d.model],
                    split,
                    *(("-",) * len(QUANTILES) if q is None else tuple(f"{v:.4g}" for v in q)),
                ]
                for d in ev.distributions
                for split, q in (("training", d.train_quantiles), ("holdout", d.holdout_quantiles))
            ],
        ),
        "",
        "Flag rates over scored readings:",
        "",
        table(
            ["model", *(r.label for r in ev.distributions[0].rates)],
            [
                [NAMES[d.model], *(f"{_rate(r.rate)} ({num(r.flagged)})" for r in d.rates)]
                for d in ev.distributions
            ],
        ),
        "",
        "Holdout flag rate per calendar month:",
        "",
        table(
            ["model", *(r.label for r in ev.distributions[0].months)],
            [[NAMES[d.model], *(_rate(r.rate) for r in d.months)] for d in ev.distributions],
        ),
        "",
        "## False-positive risk",
        "",
        f"Clean holdout: readings outside every window and outside the {TRAIN_BUFFER.days} days "
        f"before each. An **alert episode** joins flags at most {EPISODE_GAP:g} s apart, which "
        "is what an operator would see as one alert.",
        "",
        table(
            [
                "model",
                "clean scored",
                "clean flagged",
                "false-positive rate",
                "episodes",
                "episodes per day",
                f"holdout flags within {STEADY_SECONDS:g} s of a switch",
            ],
            [
                [
                    NAMES[fp.model],
                    num(fp.clean.scored),
                    num(fp.clean.flagged),
                    _rate(fp.clean.rate),
                    num(fp.episodes),
                    _float(fp.episodes_per_day, 2),
                    f"{_rate(fp.near_switch_share)} ({num(fp.near_switch_flags)})",
                ]
                for fp in ev.false_positives
            ],
        ),
        "",
    ]
    for fp in ev.false_positives:
        lines += [f"Longest false-positive episodes, {NAMES[fp.model]}:", ""]
        lines += (
            [
                table(
                    ["start", "end", "readings"],
                    [[_when(e.start), _when(e.end), num(e.readings)] for e in fp.longest],
                )
            ]
            if fp.longest
            else ["None."]
        )
        lines.append("")
    lines += [
        "## Failure periods",
        "",
        f"Lead time: the first flag in the {TRAIN_BUFFER.days}-day run-up or the window, minus "
        "the window start; negative means before the start. Lift: the run-up flag rate over the "
        "model's clean holdout rate.",
        "",
        table(
            ["model", "window", "detected", "flagged inside", "lead time", "run-up rate", "lift"],
            [
                [
                    NAMES[w.model],
                    str(w.row),
                    num(w.detected),
                    f"{_rate(w.inside.rate)} ({num(w.inside.flagged)} of {num(w.inside.scored)})",
                    lead_text(w.lead_seconds),
                    _rate(w.runup.rate),
                    _float(w.lift, 2),
                ]
                for w in ev.window_results
            ],
        ),
        "",
        "## Consistency between models",
        "",
        "On holdout readings that every model scored. Overlap: the share of one model's flags "
        "that the other also flags.",
        "",
        table(
            [
                "pair",
                "readings",
                "both flag",
                "Jaccard",
                "overlap a in b",
                "overlap b in a",
                "Spearman",
            ],
            [
                [
                    f"{NAMES[a.a]} / {NAMES[a.b]}",
                    num(a.readings),
                    num(a.both),
                    _float(a.jaccard),
                    _rate(a.a_in_b),
                    _rate(a.b_in_a),
                    _float(a.spearman),
                ]
                for a in ev.agreements
            ],
        ),
        "",
    ]
    return "\n".join(lines)


def _days(value: datetime) -> float:
    """Matplotlib's date units: days since 1970-01-01, the axis unit for datetime64 data."""
    return (value.replace(tzinfo=None) - _EPOCH).total_seconds() / 86_400.0


def write_daily_flags(r: Readings, windows: Sequence[FailureWindow], path: Path) -> None:
    fig, ax = plt.subplots(figsize=(13, 4.5), layout="constrained")
    for model in MODELS:
        days, rates = daily_rates(r, model)
        ax.plot(days, 100.0 * rates, linewidth=0.9, color=_COLORS[model], label=NAMES[model])
    for w in windows:
        ax.axvspan(_days(w.start), _days(w.end), color=_WINDOW_COLOR, alpha=0.3, linewidth=0)
    ax.set_ylabel("flagged scored readings per day (%)")
    ax.set_title("Holdout flag rate per day (shaded: documented failure windows)")
    ax.legend(loc="upper left")
    _save(fig, path)


def write_score_distributions(r: Readings, path: Path) -> None:
    fig, axes = plt.subplots(1, len(MODELS), figsize=(14, 4), layout="constrained")
    for ax, model in zip(axes, MODELS, strict=True):
        scores = r.scores[model]
        for mask, label, color in ((r.training, "training", "#9db4d0"),
                                   (~r.training, "holdout", "#d9534f")):  # fmt: skip
            values = scores[mask & ~np.isnan(scores)]
            if values.size:
                if model == BASELINE:
                    values = np.log10(values + 1.0)
                ax.hist(values, bins=100, alpha=0.6, color=color, label=label)
        ax.set_yscale("log")
        ax.set_xlabel("log10(score + 1)" if model == BASELINE else "score")
        ax.set_ylabel("readings (log)")
        ax.set_title(NAMES[model])
        ax.legend()
    _save(fig, path)

"""Summary and Markdown report for the statistical baseline (docs/reports/baseline.md).

`summarize` turns scored readings into flag rates per split and per failure-window group;
`render_baseline_report` renders them. Both are pure, with no run date in the output, so
regenerating the report from the same readings gives the same bytes.
"""

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

import numpy as np
from iip_core.features import FEATURE_NAMES

from iip_ml.baseline import TRAIN_BUFFER, Baseline, Bools, Datetimes, Floats, Ints, to_datetime64
from iip_ml.eda.markdown import num, pct, table

TOP_FEATURES = 10
# The longest feature window (iip_core.features): a reading closer than this to a compressor
# switch has windows that hold readings from both states.
SWITCH_SECONDS = 300


@dataclass(frozen=True)
class FailureWindow:
    """One documented interval on the sensor clock; `end` is inclusive."""

    row: int
    start: datetime
    end: datetime


@dataclass(frozen=True)
class RateRow:
    label: str
    readings: int
    flagged: int
    no_score: int


@dataclass(frozen=True)
class BaselineSummary:
    source: str
    reference: str
    boundary: datetime
    train_rows: int
    train_range: tuple[datetime, datetime] | None
    holdout_rows: int
    holdout_range: tuple[datetime, datetime] | None
    baseline: Baseline
    rates: list[RateRow]
    top_features: list[tuple[str, int]]
    near_switch_readings: int
    flagged_total: int
    flagged_near_switch: int


def _range(timestamps: Datetimes) -> tuple[datetime, datetime] | None:
    if timestamps.size == 0:
        return None
    first, last = timestamps.min(), timestamps.max()
    return first.astype("datetime64[s]").item(), last.astype("datetime64[s]").item()


def _rate(label: str, mask: Bools, flagged: Bools, scores: Floats) -> RateRow:
    return RateRow(
        label=label,
        readings=int(mask.sum()),
        flagged=int((flagged & mask).sum()),
        no_score=int((np.isnan(scores) & mask).sum()),
    )


def seconds_since_switch(timestamps: Datetimes, comp: Floats) -> Floats:
    """Seconds since the latest change of `comp` at or before each reading, in time order; the
    first reading counts as a change."""
    if timestamps.size == 0:
        return np.zeros(0)
    changed = np.ones(timestamps.size, dtype=bool)
    changed[1:] = comp[1:] != comp[:-1]
    ns = timestamps.astype("datetime64[ns]").astype(np.int64)
    last = np.maximum.accumulate(np.where(changed, ns, np.iinfo(np.int64).min))
    result: Floats = (ns - last) / 1e9
    return result


def summarize(
    *,
    source: str,
    reference: str,
    timestamps: Datetimes,
    training: Bools,
    boundary: datetime,
    baseline: Baseline,
    scores: Floats,
    top: Ints,
    flagged: Bools,
    comp: Floats,
    windows: Sequence[FailureWindow],
) -> BaselineSummary:
    """Flag rates for training and the holdout (overall and per compressor state, from each
    reading's `comp` value), each failure window, the run-up before each window (`TRAIN_BUFFER`
    before its start, readings inside any window excluded) and the rest."""
    holdout = ~training
    inside_any = np.zeros(timestamps.shape, dtype=bool)
    inside: list[tuple[FailureWindow, Bools]] = []
    for window in windows:
        mask = (timestamps >= to_datetime64(window.start)) & (
            timestamps <= to_datetime64(window.end)
        )
        inside.append((window, mask & holdout))
        inside_any |= mask
    runup_any = np.zeros(timestamps.shape, dtype=bool)
    runups: list[tuple[FailureWindow, Bools]] = []
    for window in windows:
        start = to_datetime64(window.start)
        mask = (timestamps >= to_datetime64(window.start - TRAIN_BUFFER)) & (timestamps < start)
        mask &= holdout & ~inside_any
        runups.append((window, mask))
        runup_any |= mask

    rates = [
        _rate("training", training, flagged, scores),
        _rate("holdout, all", holdout, flagged, scores),
    ]
    for state in baseline.states:
        name = state_name(state.comp)
        in_state = comp == state.comp
        rates.append(_rate(f"training, {name}", training & in_state, flagged, scores))
        rates.append(_rate(f"holdout, {name}", holdout & in_state, flagged, scores))
    rates += [_rate(f"holdout, inside window {w.row}", m, flagged, scores) for w, m in inside]
    rates += [
        _rate(f"holdout, {TRAIN_BUFFER.days} days before window {w.row}", m, flagged, scores)
        for w, m in runups
    ]
    rest = holdout & ~inside_any & ~runup_any
    rates.append(_rate("holdout, rest", rest, flagged, scores))

    near = seconds_since_switch(timestamps, comp) <= SWITCH_SECONDS
    counts = Counter(int(i) for i in top[flagged & holdout] if i >= 0)
    ranked = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:TOP_FEATURES]
    return BaselineSummary(
        source=source,
        reference=reference,
        boundary=boundary,
        train_rows=int(training.sum()),
        train_range=_range(timestamps[training]),
        holdout_rows=int(holdout.sum()),
        holdout_range=_range(timestamps[holdout]),
        baseline=baseline,
        rates=rates,
        top_features=[(FEATURE_NAMES[i], n) for i, n in ranked],
        near_switch_readings=int(near.sum()),
        flagged_total=int(flagged.sum()),
        flagged_near_switch=int((flagged & near).sum()),
    )


def state_name(comp: float) -> str:
    """`comp` 0 means the compressor is running (loaded), 1 that it is idle."""
    return {0.0: "running (comp 0)", 1.0: "idle (comp 1)"}.get(comp, f"comp {comp:g}")


def _g(value: float) -> str:
    return f"{value:.6g}"


def _when(value: datetime) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S")


def _span(value: tuple[datetime, datetime] | None) -> str:
    return "-" if value is None else f"{_when(value[0])} to {_when(value[1])}"


def _percent(part: int, whole: int) -> str:
    return "-" if whole == 0 else pct(100.0 * part / whole)


def render_baseline_report(summary: BaselineSummary) -> str:
    model = summary.baseline
    total = summary.train_rows + summary.holdout_rows
    lines = [
        "# Statistical baseline detector",
        "",
        "> **Generated file.** Regenerate with `uv run python scripts/baseline_detector.py`.",
        "> Code: `ml/src/iip_ml/baseline.py` (feature 16).",
        "",
        "## Data and split",
        "",
        f"Source: `{summary.source}`, {num(total)} scored readings. Failure windows: "
        f"`{summary.reference}`.",
        "",
        f"The training split ends {TRAIN_BUFFER.days} days before the earliest documented "
        "failure start, so every failure window and its run-up are in the holdout. "
        f"Boundary: **{_when(summary.boundary)}** (first holdout instant).",
        "",
        table(
            ["split", "readings", "time range"],
            [
                ["training", num(summary.train_rows), _span(summary.train_range)],
                ["holdout", num(summary.holdout_rows), _span(summary.holdout_range)],
            ],
        ),
        "",
        "## Method",
        "",
        "Parameters are fitted separately for each compressor state, the reading's own `comp` "
        "value (0 = running, 1 = idle). The compressor is idle most of the time, so a single "
        "set of parameters would describe the idle state only and score every switch-on as "
        "extreme. For each kept analog feature (`iip_core.features`), on training readings of "
        "that state only: the median and the scale = 1.4826 * MAD (median absolute deviation). "
        "Per reading, with its own state's parameters, `z = |x - median| / scale`; the score is "
        "the largest z over the kept features, ignoring missing values, and the top feature is "
        "the one that gave it. Digital features are not scored.",
        "",
        f"Threshold: the {model.quantile * 100:g}th percentile of the training scores, "
        f"**{_g(model.threshold)}**. A reading is flagged when its score is above it.",
        "",
        "## Parameters",
        "",
    ]
    for state in model.states:
        lines += [
            f"### {state_name(state.comp).capitalize()}",
            "",
            f"Fitted on {num(state.training_rows)} training readings.",
            "",
            table(
                ["feature", "median", "scale"],
                [
                    [f"`{name}`", _g(median), _g(scale)]
                    for name, median, scale in zip(
                        state.features, state.median, state.scale, strict=True
                    )
                ],
            ),
            "",
        ]
        if state.excluded:
            lines += [
                "Excluded analog features:",
                "",
                table(
                    ["feature", "reason"],
                    [[f"`{name}`", reason] for name, reason in state.excluded.items()],
                ),
                "",
            ]
    lines += [
        "## Flag rates",
        "",
        "Failure windows are compared on the sensor clock; a window's end is inclusive. The "
        f"{TRAIN_BUFFER.days}-day run-up rows leave out readings inside any failure window.",
        "",
        table(
            ["readings group", "readings", "flagged", "rate", "no score"],
            [
                [
                    r.label,
                    num(r.readings),
                    num(r.flagged),
                    _percent(r.flagged, r.readings),
                    num(r.no_score),
                ]
                for r in summary.rates
            ],
        ),
        "",
        "## Top features among flagged holdout readings",
        "",
    ]
    if summary.top_features:
        lines.append(
            table(
                ["feature", "flagged readings"],
                [[f"`{name}`", num(count)] for name, count in summary.top_features],
            )
        )
    else:
        lines.append("No holdout reading is flagged.")
    lines += [
        "",
        "## Limits",
        "",
        "- No labels are used for fitting: the failure windows are evaluation context only.",
        f"- **Compressor switches dominate.** {num(summary.flagged_near_switch)} of "
        f"{num(summary.flagged_total)} flagged readings "
        f"({_percent(summary.flagged_near_switch, summary.flagged_total)}) are within "
        f"{SWITCH_SECONDS} s of a change of `comp`, against "
        f"{_percent(summary.near_switch_readings, total)} of all readings. The lag, difference "
        "and window features of such a reading span both states, and the idle state's spread is "
        "tiny, so a few running values give a z in the thousands. Fitting per state moves this "
        "artefact from switch-ons to switch-offs but does not remove it. The ML features and "
        "models (feature 17) need to handle switches; this baseline is kept as the simple "
        "reference they must beat.",
        "- The threshold flags about "
        f"{(1 - model.quantile) * 100:g} % of training readings by construction.",
        "- A fuller evaluation against the failure periods, and the comparison with the ML "
        "models, follow in feature 18.",
        "",
    ]
    return "\n".join(lines)

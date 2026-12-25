"""Evaluation of the anomaly detectors against the documented failure periods (feature 18).

Measures, without tuning anything: the statistical baseline (feature 16) and the Isolation
Forest and LOF models (feature 17b), from the score files they wrote. `align` joins them per
reading; `evaluate` computes the distribution, the false-positive risk, the per-window comparison
and the consistency between models. Pure: no I/O, no clock, no randomness.

Undefined values (no scored readings, a zero clean rate) are `None`, never 0 or infinity.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final

import numpy as np
import numpy.typing as npt
import pandas as pd
from scipy.stats import spearmanr

from iip_ml.anomaly import clean_holdout
from iip_ml.baseline import TRAIN_BUFFER, to_datetime64
from iip_ml.baseline_report import SWITCH_SECONDS, FailureWindow, seconds_since_switch

BASELINE: Final = "baseline"
ISOLATION_FOREST: Final = "isolation_forest"
LOF: Final = "lof"
MODELS: Final = (BASELINE, ISOLATION_FOREST, LOF)
EPISODE_GAP: Final = 300.0  # seconds; the longest feature window
QUANTILES: Final = (0.0, 0.01, 0.5, 0.9, 0.99, 0.999, 1.0)
LONGEST_EPISODES: Final = 10
STATES: Final = ((0.0, "running (comp 0)"), (1.0, "idle (comp 1)"))

Floats = npt.NDArray[np.float64]
Bools = npt.NDArray[np.bool_]
Datetimes = npt.NDArray[np.datetime64]


@dataclass(frozen=True)
class Readings:
    """One row per reading, in time order; timestamps are naive UTC `datetime64[ns]`."""

    timestamps: Datetimes
    training: Bools
    steady: Bools
    comp: Floats
    scores: dict[str, Floats]
    flagged: dict[str, Bools]

    def scored(self, model: str) -> Bools:
        result: Bools = ~np.isnan(self.scores[model])
        return result


def _naive_utc(series: pd.Series) -> Datetimes:
    ts = pd.to_datetime(series)
    if ts.dt.tz is not None:
        ts = ts.dt.tz_convert("UTC").dt.tz_localize(None)
    result: Datetimes = ts.to_numpy(dtype="datetime64[ns]")
    return result


def align(baseline: pd.DataFrame, anomaly: pd.DataFrame, comp: pd.DataFrame) -> Readings:
    """Join the baseline scores (`event_id`, `timestamp`, `split`, `score`, `flagged`), the
    17b scores (`event_id`, `model`, `score`, `status`, `is_anomaly`) and the raw `timestamp`
    / `COMP` columns per reading. Raises `ValueError` naming the counts when they do not cover
    the same readings, which means a score file is stale."""
    base = baseline.set_index("event_id")
    frames = {m: anomaly[anomaly["model"] == m].set_index("event_id") for m in MODELS[1:]}
    ids = set(base.index)
    for model, frame in frames.items():
        if len(frame) != len(base) or set(frame.index) != ids:
            raise ValueError(
                f"score files disagree: baseline has {len(base):,} readings, "
                f"{model} has {len(frame):,}; rerun the older script"
            )
    base = base.assign(ts=_naive_utc(base["timestamp"])).sort_values("ts", kind="stable")
    raw = pd.Series(comp["COMP"].to_numpy(dtype=np.float64), index=_naive_utc(comp["timestamp"]))
    if raw.index.has_duplicates or len(raw) != len(base) or not raw.index.isin(base["ts"]).all():
        raise ValueError(
            f"the raw Parquet has {len(raw):,} readings and the score files {len(base):,}; "
            "rerun the score scripts on the current Parquet"
        )
    order = base.index
    status = frames[ISOLATION_FOREST]["status"].reindex(order)
    scores = {BASELINE: base["score"].to_numpy(dtype=np.float64, na_value=np.nan)}
    flagged = {BASELINE: base["flagged"].to_numpy(dtype=bool)}
    for model, frame in frames.items():
        scores[model] = frame["score"].reindex(order).to_numpy(dtype=np.float64, na_value=np.nan)
        flagged[model] = frame["is_anomaly"].reindex(order).to_numpy(dtype=bool)
    timestamps: Datetimes = base["ts"].to_numpy(dtype="datetime64[ns]")
    return Readings(
        timestamps=timestamps,
        training=(base["split"] == "train").to_numpy(dtype=bool),
        steady=(status != "transition").to_numpy(dtype=bool),
        comp=raw.reindex(base["ts"]).to_numpy(dtype=np.float64),
        scores=scores,
        flagged=flagged,
    )


# --- building blocks


@dataclass(frozen=True)
class Rate:
    label: str
    scored: int
    flagged: int

    @property
    def rate(self) -> float | None:
        return self.flagged / self.scored if self.scored else None


def rate(label: str, r: Readings, model: str, mask: Bools) -> Rate:
    """Flagged over scored readings of `model` within `mask`."""
    scored = mask & r.scored(model)
    return Rate(label, int(scored.sum()), int((scored & r.flagged[model]).sum()))


@dataclass(frozen=True)
class Episode:
    start: datetime
    end: datetime
    readings: int

    @property
    def seconds(self) -> float:
        return (self.end - self.start).total_seconds()


def _dt(value: np.datetime64) -> datetime:
    return pd.Timestamp(value).to_pydatetime()


def episodes(timestamps: Datetimes, flagged: Bools, gap: float = EPISODE_GAP) -> list[Episode]:
    """Flagged readings, in time order, with neighbouring flags at most `gap` s apart merged."""
    times = timestamps[flagged]
    if times.size == 0:
        return []
    seconds = np.diff(times).astype("timedelta64[ns]").astype(np.int64) / 1e9
    breaks = np.flatnonzero(seconds > gap)
    starts = np.r_[0, breaks + 1]
    ends = np.r_[breaks, times.size - 1]
    return [
        Episode(_dt(times[s]), _dt(times[e]), int(e - s + 1))
        for s, e in zip(starts, ends, strict=True)
    ]


def _quantiles(values: Floats) -> tuple[float, ...] | None:
    values = values[~np.isnan(values)]
    return tuple(float(q) for q in np.quantile(values, QUANTILES)) if values.size else None


# --- sections


@dataclass(frozen=True)
class Distribution:
    model: str
    train_quantiles: tuple[float, ...] | None
    holdout_quantiles: tuple[float, ...] | None
    rates: tuple[Rate, ...]  # training, holdout, holdout per state
    months: tuple[Rate, ...]  # holdout per calendar month, label `YYYY-MM`


@dataclass(frozen=True)
class FalsePositives:
    model: str
    clean: Rate
    episodes: int
    clean_days: int
    near_switch_flags: int
    holdout_flags: int
    longest: tuple[Episode, ...]

    @property
    def episodes_per_day(self) -> float | None:
        return self.episodes / self.clean_days if self.clean_days else None

    @property
    def near_switch_share(self) -> float | None:
        return self.near_switch_flags / self.holdout_flags if self.holdout_flags else None


@dataclass(frozen=True)
class WindowResult:
    model: str
    row: int
    inside: Rate
    runup: Rate
    lead_seconds: float | None  # first flag in run-up or window minus the start
    lift: float | None  # run-up rate over the clean holdout rate

    @property
    def detected(self) -> bool:
        return self.inside.flagged > 0


@dataclass(frozen=True)
class Agreement:
    a: str
    b: str
    readings: int  # holdout readings scored by every model
    both: int
    a_flags: int
    b_flags: int
    spearman: float | None

    @property
    def jaccard(self) -> float | None:
        union = self.a_flags + self.b_flags - self.both
        return self.both / union if union else None

    @property
    def a_in_b(self) -> float | None:
        """Share of `a`'s flags that `b` also flags."""
        return self.both / self.a_flags if self.a_flags else None

    @property
    def b_in_a(self) -> float | None:
        return self.both / self.b_flags if self.b_flags else None


@dataclass(frozen=True)
class Evaluation:
    windows: tuple[FailureWindow, ...]
    train_rows: int
    holdout_rows: int
    holdout_steady: int
    distributions: tuple[Distribution, ...]
    false_positives: tuple[FalsePositives, ...]
    window_results: tuple[WindowResult, ...]
    agreements: tuple[Agreement, ...]


def _months(timestamps: Datetimes) -> npt.NDArray[np.str_]:
    result: npt.NDArray[np.str_] = timestamps.astype("datetime64[M]").astype(str)
    return result


def _in_window(timestamps: Datetimes, w: FailureWindow) -> Bools:
    result: Bools = (timestamps >= to_datetime64(w.start)) & (timestamps <= to_datetime64(w.end))
    return result


def distribution(r: Readings, model: str) -> Distribution:
    holdout = ~r.training
    months = _months(r.timestamps)
    return Distribution(
        model=model,
        train_quantiles=_quantiles(r.scores[model][r.training]),
        holdout_quantiles=_quantiles(r.scores[model][holdout]),
        rates=(
            rate("training", r, model, r.training),
            rate("holdout", r, model, holdout),
            *(rate(f"holdout, {name}", r, model, holdout & (r.comp == c)) for c, name in STATES),
        ),
        months=tuple(
            rate(str(m), r, model, holdout & (months == m)) for m in np.unique(months[holdout])
        ),
    )


def false_positives(r: Readings, model: str, clean: Bools) -> FalsePositives:
    flags = r.flagged[model] & clean
    found = episodes(r.timestamps, flags)
    longest = sorted(found, key=lambda e: (-e.readings, e.start))[:LONGEST_EPISODES]
    holdout_flags = r.flagged[model] & ~r.training
    near = seconds_since_switch(r.timestamps, r.comp) <= SWITCH_SECONDS
    return FalsePositives(
        model=model,
        clean=rate("clean holdout", r, model, clean),
        episodes=len(found),
        clean_days=int(np.unique(r.timestamps[clean].astype("datetime64[D]")).size),
        near_switch_flags=int((holdout_flags & near).sum()),
        holdout_flags=int(holdout_flags.sum()),
        longest=tuple(longest),
    )


def window_results(
    r: Readings, model: str, windows: Sequence[FailureWindow], clean_rate: float | None
) -> list[WindowResult]:
    holdout = ~r.training
    inside_any = np.zeros(r.timestamps.shape, dtype=bool)
    for w in windows:
        inside_any |= _in_window(r.timestamps, w)
    results = []
    for w in windows:
        inside = _in_window(r.timestamps, w) & holdout
        start = to_datetime64(w.start)
        runup = (
            (r.timestamps >= to_datetime64(w.start - TRAIN_BUFFER))
            & (r.timestamps < start)
            & holdout
            & ~inside_any
        )
        hits = np.flatnonzero((inside | runup) & r.flagged[model])
        lead = (
            float((r.timestamps[hits[0]] - start) / np.timedelta64(1, "s")) if hits.size else None
        )
        runup_rate = rate("run-up", r, model, runup)
        lift = (
            runup_rate.rate / clean_rate
            if runup_rate.rate is not None and clean_rate not in (None, 0.0)
            else None
        )
        results.append(
            WindowResult(
                model=model,
                row=w.row,
                inside=rate("inside", r, model, inside),
                runup=runup_rate,
                lead_seconds=lead,
                lift=lift,
            )
        )
    return results


def agreements(r: Readings, models: Sequence[str] = MODELS) -> list[Agreement]:
    """Pairwise flag overlap and score rank correlation on holdout readings scored by all."""
    common = ~r.training
    for model in models:
        common &= r.scored(model)
    out = []
    for i, a in enumerate(models):
        for b in models[i + 1 :]:
            fa, fb = r.flagged[a] & common, r.flagged[b] & common
            rho: float | None = None
            sa, sb = r.scores[a][common], r.scores[b][common]
            if sa.size > 1 and np.ptp(sa) > 0 and np.ptp(sb) > 0:  # constant: undefined
                rho = float(spearmanr(sa, sb).statistic)
            out.append(
                Agreement(
                    a=a,
                    b=b,
                    readings=int(common.sum()),
                    both=int((fa & fb).sum()),
                    a_flags=int(fa.sum()),
                    b_flags=int(fb.sum()),
                    spearman=rho,
                )
            )
    return out


def evaluate(r: Readings, windows: Sequence[FailureWindow]) -> Evaluation:
    clean = clean_holdout(r.timestamps, r.training, windows)
    fps = tuple(false_positives(r, m, clean) for m in MODELS)
    return Evaluation(
        windows=tuple(windows),
        train_rows=int(r.training.sum()),
        holdout_rows=int((~r.training).sum()),
        holdout_steady=int((r.steady & ~r.training).sum()),
        distributions=tuple(distribution(r, m) for m in MODELS),
        false_positives=fps,
        window_results=tuple(
            result for fp in fps for result in window_results(r, fp.model, windows, fp.clean.rate)
        ),
        agreements=tuple(agreements(r)),
    )


def daily_rates(r: Readings, model: str) -> tuple[Datetimes, Floats]:
    """Holdout days and the flag rate over scored readings that day (NaN when none scored)."""
    holdout = ~r.training
    days = r.timestamps.astype("datetime64[D]")
    unique = np.unique(days[holdout])
    scored = holdout & r.scored(model)
    rates: Floats = np.full(unique.size, np.nan)
    index = np.searchsorted(unique, days)
    counts = np.bincount(index[scored], minlength=unique.size)
    hits = np.bincount(index[scored & r.flagged[model]], minlength=unique.size)
    nonzero = counts > 0
    rates[nonzero] = hits[nonzero] / counts[nonzero]
    result: Datetimes = unique.astype("datetime64[ns]")
    return result, rates


def lead_text(seconds: float | None) -> str:
    """`-3d 4h` style; `none` when there was no flag."""
    if seconds is None:
        return "none"
    sign = "-" if seconds < 0 else "+"
    delta = timedelta(seconds=abs(round(seconds)))
    hours, rest = divmod(delta.seconds, 3600)
    return f"{sign}{delta.days}d {hours}h {rest // 60}m"

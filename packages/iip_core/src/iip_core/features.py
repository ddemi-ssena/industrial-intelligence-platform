"""Model input features, computed incrementally and chronologically safe (docs/features.md).

One `FeatureState` per machine is fed that machine's readings in time order and returns each
reading's features computed from that reading and earlier ones only. Training folds the same
state over the history (`compute_features`) and the online scorer calls it event by event, so
both see identical features (ADR-0001: the scorer shares feature code with training).

Per analog sensor: the previous value (`lag_1`), the change from it (`diff_1`), the change per
second (`rate_1`) and the mean and sample standard deviation over the last 60 s and 300 s,
current reading included. The digital sensors pass through as floats. `comp_age_s` is the
seconds since `COMP` last changed within the current history; the reading that starts a history
counts as a change (age 0). A gap above 60 s clears a machine's history; a reading not later
than the previous one raises `ChronologyError`.

Pure Python, no I/O: windows keep running sums of deviations from an anchor value, re-anchored
(and recomputed from the window) whenever the anchoring reading leaves it, so float error cannot
accumulate and a constant signal has a standard deviation of exactly 0.
"""

import math
from collections import deque
from collections.abc import Iterable, Iterator
from datetime import datetime, timedelta
from typing import Final

from iip_core.events import ANALOG_SENSORS, DIGITAL_SENSORS, SensorEvent

GAP_RESET_SECONDS: Final = 60.0
WINDOWS_SECONDS: Final = (60, 300)
_WINDOW_SUFFIXES: Final = tuple(f"{st}_{w}s" for w in WINDOWS_SECONDS for st in ("mean", "std"))
_SUFFIXES: Final = ("lag_1", "diff_1", "rate_1", *_WINDOW_SUFFIXES)
ANALOG_FEATURES: Final = tuple(f"{s.lower()}_{x}" for s in ANALOG_SENSORS for x in _SUFFIXES)
DIGITAL_FEATURES: Final = tuple(s.lower() for s in DIGITAL_SENSORS)
COMP_AGE: Final = "comp_age_s"
FEATURE_NAMES: Final = (*ANALOG_FEATURES, *DIGITAL_FEATURES, COMP_AGE)

Features = dict[str, float | None]
_N: Final = len(ANALOG_SENSORS)


class ChronologyError(ValueError):
    """A reading is not later than the previous reading of the same machine."""


class _Window:
    """Readings with timestamp in (t - span, t], with running sums per analog sensor."""

    def __init__(self, span: float) -> None:
        self.span = span
        self.items: deque[tuple[float, tuple[float, ...]]] = deque()
        self.anchor: tuple[float, ...] = (0.0,) * _N
        self.anchor_ts = 0.0
        self.sums = [0.0] * _N
        self.squares = [0.0] * _N

    def clear(self) -> None:
        self.items.clear()

    def add(self, ts: float, values: tuple[float, ...]) -> None:
        cutoff = ts - self.span
        dropped_anchor = False
        while self.items and self.items[0][0] <= cutoff:
            old_ts, old = self.items.popleft()
            dropped_anchor = dropped_anchor or old_ts == self.anchor_ts
            for i in range(_N):
                d = old[i] - self.anchor[i]
                self.sums[i] -= d
                self.squares[i] -= d * d
        self.items.append((ts, values))
        if len(self.items) == 1 or dropped_anchor:
            self._recompute()
            return
        for i in range(_N):
            d = values[i] - self.anchor[i]
            self.sums[i] += d
            self.squares[i] += d * d

    def _recompute(self) -> None:
        self.anchor_ts, self.anchor = self.items[0]
        self.sums = [0.0] * _N
        self.squares = [0.0] * _N
        for _, values in self.items:
            for i in range(_N):
                d = values[i] - self.anchor[i]
                self.sums[i] += d
                self.squares[i] += d * d

    def stats(self, i: int) -> tuple[float, float | None]:
        n = len(self.items)
        mean_dev = self.sums[i] / n
        mean = self.anchor[i] + mean_dev
        if n < 2:
            return mean, None
        variance = (self.squares[i] - self.sums[i] * mean_dev) / (n - 1)
        return mean, math.sqrt(max(variance, 0.0))


class FeatureState:
    """The feature history of one machine."""

    def __init__(self, machine_id: str) -> None:
        self.machine_id = machine_id
        self._last: tuple[datetime, float, tuple[float, ...]] | None = None
        self._windows = [_Window(float(w)) for w in WINDOWS_SECONDS]
        self._comp: tuple[float, float] = (0.0, 0.0)  # (COMP value, ts it took that value)

    def update(self, event: SensorEvent) -> Features:
        """The features of `event`; raises `ChronologyError` (state unchanged) if it is not
        later than this machine's previous reading, `ValueError` for a non-UTC timestamp."""
        when = event.timestamp
        if when.utcoffset() != timedelta(0):
            raise ValueError(f"timestamp must be timezone-aware UTC, got {when!r}")
        ts = when.timestamp()
        values = tuple(float(event.sensor_data[s]) for s in ANALOG_SENSORS)
        previous = self._last
        if previous is not None and ts <= previous[1]:
            raise ChronologyError(
                f"machine {self.machine_id}: reading at {when.isoformat()} is not later than "
                f"the previous reading at {previous[0].isoformat()}"
            )
        if previous is not None and ts - previous[1] > GAP_RESET_SECONDS:
            previous = None
            for window in self._windows:
                window.clear()
        for window in self._windows:
            window.add(ts, values)
        self._last = (when, ts, values)
        comp = float(event.sensor_data["COMP"])
        if previous is None or comp != self._comp[0]:
            self._comp = (comp, ts)

        out: Features = {}
        for i, sensor in enumerate(ANALOG_SENSORS):
            name = sensor.lower()
            if previous is None:
                out[f"{name}_lag_1"] = out[f"{name}_diff_1"] = out[f"{name}_rate_1"] = None
            else:
                diff = values[i] - previous[2][i]
                out[f"{name}_lag_1"] = previous[2][i]
                out[f"{name}_diff_1"] = diff
                out[f"{name}_rate_1"] = diff / (ts - previous[1])
            for seconds, window in zip(WINDOWS_SECONDS, self._windows, strict=True):
                mean, std = window.stats(i)
                out[f"{name}_mean_{seconds}s"] = mean
                out[f"{name}_std_{seconds}s"] = std
        for sensor in DIGITAL_SENSORS:
            out[sensor.lower()] = float(event.sensor_data[sensor])
        out[COMP_AGE] = ts - self._comp[1]
        return out


class FeatureBuilder:
    """One `FeatureState` per machine; machines never affect each other."""

    def __init__(self) -> None:
        self._states: dict[str, FeatureState] = {}

    def features_for(self, event: SensorEvent) -> Features:
        state = self._states.get(event.machine_id)
        if state is None:
            state = self._states[event.machine_id] = FeatureState(event.machine_id)
        return state.update(event)


def compute_features(events: Iterable[SensorEvent]) -> Iterator[tuple[str, Features]]:
    """`(event_id, features)` for each event, in order, folding one fresh `FeatureBuilder`.
    Each machine's events must be in strictly increasing time order (`ChronologyError`)."""
    builder = FeatureBuilder()
    for event in events:
        yield event.event_id, builder.features_for(event)

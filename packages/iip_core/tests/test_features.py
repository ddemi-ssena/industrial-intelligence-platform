"""Features: names, lag/diff/rate, gap reset, chronology, rolling windows against a brute-force
reference, and the per-machine builder."""

import math
import random
import statistics
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta, timezone

import pytest
from iip_core import events as ev
from iip_core.features import (
    ANALOG_FEATURES,
    COMP_AGE,
    FEATURE_NAMES,
    GAP_RESET_SECONDS,
    WINDOWS_SECONDS,
    ChronologyError,
    FeatureBuilder,
    Features,
    FeatureState,
    compute_features,
)

T0 = datetime(2020, 2, 1, tzinfo=UTC)
MACHINE = ev.DEFAULT_MACHINE_ID


def _event(
    seconds: float,
    tp2: float = 1.0,
    machine: str = MACHINE,
    analog: Sequence[float] | None = None,
    comp: float = 1.0,
) -> ev.SensorEvent:
    values = dict(zip(ev.ANALOG_SENSORS, analog or [tp2] + [2.0] * 6, strict=True))
    values.update(dict.fromkeys(ev.DIGITAL_SENSORS, 0.0))
    values["COMP"] = comp
    return ev.SensorEvent(
        event_id=f"{machine}-{seconds}",
        machine_id=machine,
        timestamp=T0 + timedelta(seconds=seconds),
        sensor_data=values,
    )


def _run(*events: ev.SensorEvent) -> list[Features]:
    state = FeatureState(MACHINE)
    return [state.update(e) for e in events]


# --- names, lag/diff/rate, gaps, chronology


def test_feature_names_are_fixed_and_ordered() -> None:
    assert len(FEATURE_NAMES) == 58 and len(set(FEATURE_NAMES)) == 58
    assert FEATURE_NAMES[:7] == (
        "tp2_lag_1", "tp2_diff_1", "tp2_rate_1",
        "tp2_mean_60s", "tp2_std_60s", "tp2_mean_300s", "tp2_std_300s",
    )  # fmt: skip
    assert len(ANALOG_FEATURES) == 49
    assert FEATURE_NAMES[49:57] == tuple(s.lower() for s in ev.DIGITAL_SENSORS)
    assert FEATURE_NAMES[57] == COMP_AGE == "comp_age_s"


def test_every_output_has_exactly_the_names_in_order() -> None:
    for features in _run(_event(0), _event(10)):
        assert tuple(features) == FEATURE_NAMES


def test_the_first_reading_has_no_lag_diff_or_rate() -> None:
    (first,) = _run(_event(0, tp2=3.0))
    assert first["tp2_lag_1"] is first["tp2_diff_1"] is first["tp2_rate_1"] is None
    assert first["tp2_mean_60s"] == 3.0 and first["tp2_std_60s"] is None
    assert first["comp"] == 1.0 and first["towers"] == 0.0


def test_comp_age_grows_while_comp_holds_and_resets_on_a_change() -> None:
    ages = [
        f[COMP_AGE]
        for f in _run(
            _event(0, comp=1.0),
            _event(10, comp=1.0),
            _event(25, comp=1.0),
            _event(35, comp=0.0),
            _event(45, comp=0.0),
            _event(55, comp=1.0),
        )
    ]
    assert ages == [0.0, 10.0, 25.0, 0.0, 10.0, 0.0]


def test_comp_age_restarts_after_a_gap_reset() -> None:
    gap = GAP_RESET_SECONDS + 10
    ages = [f[COMP_AGE] for f in _run(_event(0), _event(10), _event(10 + gap), _event(20 + gap))]
    assert ages == [0.0, 10.0, 0.0, 10.0]


def test_a_rejected_reading_leaves_comp_age_unchanged() -> None:
    state = FeatureState(MACHINE)
    state.update(_event(0))
    state.update(_event(10))
    with pytest.raises(ChronologyError):
        state.update(_event(10, comp=0.0))
    assert state.update(_event(20))[COMP_AGE] == 20.0


def test_lag_diff_and_rate_on_a_hand_made_sequence() -> None:
    _, second, third = _run(_event(0, 1.0), _event(10, 4.0), _event(15, 3.0))
    assert (second["tp2_lag_1"], second["tp2_diff_1"], second["tp2_rate_1"]) == (1.0, 3.0, 0.3)
    assert (third["tp2_lag_1"], third["tp2_diff_1"], third["tp2_rate_1"]) == (4.0, -1.0, -0.2)
    assert third["h1_diff_1"] == 0.0


def test_a_gap_of_exactly_60_s_keeps_history_and_61_s_resets_it() -> None:
    assert GAP_RESET_SECONDS == 60
    kept = _run(_event(0, 1.0), _event(60, 2.0))[1]
    assert kept["tp2_lag_1"] == 1.0
    assert kept["tp2_mean_300s"] == 1.5  # both readings in the 300 s window
    reset = _run(_event(0, 1.0), _event(61, 2.0))[1]
    assert reset["tp2_lag_1"] is reset["tp2_diff_1"] is reset["tp2_rate_1"] is None
    assert reset["tp2_mean_300s"] == 2.0 and reset["tp2_std_300s"] is None


@pytest.mark.parametrize("seconds", [10, 5])
def test_equal_or_earlier_readings_raise_and_leave_the_state(seconds: int) -> None:
    state = FeatureState(MACHINE)
    state.update(_event(0, 1.0))
    state.update(_event(10, 2.0))
    with pytest.raises(ChronologyError, match=MACHINE) as caught:
        state.update(_event(seconds, 9.0))
    assert "2020-02-01T00:00:10+00:00" in str(caught.value)
    after = state.update(_event(20, 4.0))
    assert after["tp2_lag_1"] == 2.0
    assert after["tp2_mean_60s"] == pytest.approx((1.0 + 2.0 + 4.0) / 3)


@pytest.mark.parametrize(
    "when",
    [datetime(2020, 2, 1), datetime(2020, 2, 1, tzinfo=timezone(timedelta(hours=3)))],
)
def test_a_naive_or_non_utc_timestamp_is_rejected(when: datetime) -> None:
    bad = ev.SensorEvent("x", MACHINE, when, _event(0).sensor_data)
    state = FeatureState(MACHINE)
    with pytest.raises(ValueError, match="UTC"):
        state.update(bad)
    assert state.update(_event(0))["tp2_lag_1"] is None  # nothing was kept


# --- rolling windows


def test_the_window_excludes_a_reading_exactly_60_s_old() -> None:
    out = _run(_event(0, 1.0), _event(30, 2.0), _event(60, 6.0))[2]
    assert out["tp2_mean_60s"] == 4.0  # (2 + 6) / 2; the 0 s reading is out
    assert out["tp2_mean_300s"] == 3.0


def test_the_window_includes_a_reading_59_9_s_old() -> None:
    out = _run(_event(0.1, 1.0), _event(30, 2.0), _event(60, 6.0))[2]
    assert out["tp2_mean_60s"] == 3.0


def test_std_is_the_sample_standard_deviation() -> None:
    out = _run(_event(0, 1.0), _event(10, 2.0), _event(20, 4.0))[2]
    assert math.isclose(out["tp2_std_60s"] or -1, statistics.stdev([1.0, 2.0, 4.0]))


def test_a_long_constant_run_has_a_std_of_exactly_zero() -> None:
    for out in _run(*(_event(s * 10, 7.3) for s in range(500))):
        assert out["tp2_std_60s"] in (None, 0.0) and out["tp2_std_300s"] in (None, 0.0)
    after_change = _run(*(_event(s * 10, 0.1 * s) for s in range(100)),
                        *(_event(1000 + s * 10, 7.3) for s in range(60)))[-1]  # fmt: skip
    assert after_change["tp2_std_300s"] == 0.0 and after_change["tp2_std_60s"] == 0.0


def test_a_reset_clears_the_windows() -> None:
    out = _run(_event(0, 100.0), _event(10, 100.0), _event(200, 1.0), _event(210, 3.0))[3]
    assert out["tp2_mean_300s"] == 2.0 and out["tp2_mean_60s"] == 2.0


def _reference(events: Sequence[ev.SensorEvent]) -> list[Features]:
    """Brute force: each reading's features from the full kept history with `statistics`."""
    results: list[Features] = []
    history: list[ev.SensorEvent] = []
    for event in events:
        if history and (event.timestamp - history[-1].timestamp).total_seconds() > 60:
            history = []
        previous = history[-1] if history else None
        history.append(event)
        out: Features = {}
        for sensor in ev.ANALOG_SENSORS:
            name, value = sensor.lower(), event.sensor_data[sensor]
            if previous is None:
                out[f"{name}_lag_1"] = out[f"{name}_diff_1"] = out[f"{name}_rate_1"] = None
            else:
                lag = previous.sensor_data[sensor]
                dt = (event.timestamp - previous.timestamp).total_seconds()
                out[f"{name}_lag_1"], out[f"{name}_diff_1"] = lag, value - lag
                out[f"{name}_rate_1"] = (value - lag) / dt
            for w in WINDOWS_SECONDS:
                inside = [
                    h.sensor_data[sensor]
                    for h in history
                    if (event.timestamp - h.timestamp).total_seconds() < w
                ]
                out[f"{name}_mean_{w}s"] = statistics.mean(inside)
                out[f"{name}_std_{w}s"] = statistics.stdev(inside) if len(inside) > 1 else None
        for sensor in ev.DIGITAL_SENSORS:
            out[sensor.lower()] = float(event.sensor_data[sensor])
        since = len(history) - 1  # walk back over the kept history while COMP is unchanged
        while since > 0 and history[since - 1].sensor_data["COMP"] == event.sensor_data["COMP"]:
            since -= 1
        out[COMP_AGE] = (event.timestamp - history[since].timestamp).total_seconds()
        results.append(out)
    return results


@pytest.mark.parametrize("seed", range(5))
def test_the_incremental_state_matches_the_brute_force_reference(seed: int) -> None:
    rng = random.Random(seed)
    seconds, events = 0.0, []
    for _ in range(600):
        seconds += rng.choice([10.0, 10.0, 10.0, 1.0, 7.5, 59.0, 60.0, 61.0, 3600.0])
        level = rng.choice([0.0, 8.5, 70.0])
        analog = [level + rng.gauss(0, rng.choice([0.0, 0.01, 1.0])) for _ in ev.ANALOG_SENSORS]
        events.append(_event(seconds, analog=analog, comp=float(rng.random() < 0.5)))
    got, expected = _run(*events), _reference(events)
    for index, (g, e) in enumerate(zip(got, expected, strict=True)):
        assert tuple(g) == tuple(e)
        for name in FEATURE_NAMES:
            a, b = g[name], e[name]
            if a is None or b is None:
                assert a is b, (index, name)
            else:
                assert math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-9), (index, name, a, b)


# --- builder and batch helper


def test_machines_are_independent() -> None:
    builder = FeatureBuilder()
    builder.features_for(_event(0, 1.0, machine="A"))
    builder.features_for(_event(5, 50.0, machine="B"))
    a = builder.features_for(_event(10, 3.0, machine="A"))
    b = builder.features_for(_event(15, 52.0, machine="B"))
    assert (a["tp2_lag_1"], a["tp2_mean_60s"]) == (1.0, 2.0)
    assert (b["tp2_lag_1"], b["tp2_mean_60s"]) == (50.0, 51.0)
    builder.features_for(_event(20, 1.0, machine="B"))  # B moving on does not touch A
    assert builder.features_for(_event(12, 1.0, machine="A"))["tp2_lag_1"] == 3.0


def test_compute_features_equals_calls_on_a_fresh_builder() -> None:
    events = [_event(s, float(s % 7), machine="AB"[s % 2]) for s in range(0, 400, 5)]
    builder = FeatureBuilder()
    expected = [(e.event_id, builder.features_for(e)) for e in events]
    assert list(compute_features(events)) == expected


def test_an_out_of_order_event_in_a_batch_names_the_machine_and_both_times() -> None:
    events = [_event(0), _event(20), _event(10)]
    with pytest.raises(ChronologyError) as caught:
        list(compute_features(events))
    message = str(caught.value)
    assert MACHINE in message
    assert "00:00:10+00:00" in message and "00:00:20+00:00" in message

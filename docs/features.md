# Model input features (`iip_core.features`)

The anomaly models (features 16-17) and the online scorer (feature 19) use the same feature
code, as ADR-0001 requires: one incremental state per machine, fed that machine's readings in
time order. It is pure Python with no I/O and no dependency beyond `iip_core`, in
`packages/iip_core/src/iip_core/features.py`.

## Using it

```python
from iip_core.features import FEATURE_NAMES, FeatureBuilder, compute_features

# Streaming (scorer): one builder, one call per validated SensorEvent.
builder = FeatureBuilder()
features = builder.features_for(event)  # dict: name -> float | None

# Batch (training): the same builder folded over events sorted by time per machine.
for event_id, features in compute_features(events):
    ...
```

- `FeatureBuilder` keeps one `FeatureState` per `machine_id`, so machines never affect each
  other.
- `compute_features` uses a fresh builder, so the batch and streaming outputs are equal by
  construction.
- Each output has exactly the keys in `FEATURE_NAMES`, in that order. Use that tuple as the
  model's column order.

## The 58 features

For each analog sensor (`tp2`, `tp3`, `h1`, `dv_pressure`, `reservoirs`, `oil_temperature`,
`motor_current`), in this order:

| name | value for the reading at `t`, previous kept reading `p` | `None` when |
|---|---|---|
| `<s>_lag_1` | value at `p` | no `p` (first reading, or right after a reset) |
| `<s>_diff_1` | value at `t` − value at `p` | no `p` |
| `<s>_rate_1` | `diff_1` / seconds between `p` and `t` | no `p` |
| `<s>_mean_60s` | mean of the readings in `(t − 60 s, t]` | never |
| `<s>_std_60s` | sample standard deviation (n − 1) of the same readings | fewer than 2 readings |
| `<s>_mean_300s`, `<s>_std_300s` | the same over `(t − 300 s, t]` | as above |

The windows include the current reading. A reading exactly 60 s old is outside the 60 s window.
The standard deviation matches dbt's `stddev_samp`.

The digital sensors (`comp`, `dv_eletric`, `towers`, `mpg`, `lps`, `pressure_switch`,
`oil_level`, `caudal_impulses`) pass through unchanged as floats, 0.0 or 1.0.

The last feature, `comp_age_s` (`COMP_AGE`), is the seconds since `COMP` last changed within the
machine's current history, never `None`. The reading that starts a history (the first one, or
the first after a gap reset) counts as a change, so its age is 0. The ML models (feature 17b)
use it only to tell steady readings from compressor transitions, not as a model input. It
differs from `iip_ml.baseline_report.seconds_since_switch`, which ignores gaps, only after a
reset.

Nulls are left as `None`. Filling them (imputation) is the models' choice (features 16-17).

## Gaps and order

- **Gap reset:** when a reading comes more than 60 s after the machine's previous reading
  (strictly; exactly 60 s keeps the history), the history is cleared first. That is 6× the
  modal 10 s step (docs/reports/eda-timeseries.md). No difference or rate spans missing data,
  and the windows restart from the new reading.
- **Chronology:** a reading at the same time as, or earlier than, the machine's previous
  reading raises `ChronologyError`. The message names the machine and both timestamps, and the
  state is left unchanged. The caller drops duplicates and late events; the scorer decides how
  in feature 19.
- **Timestamps** must be timezone-aware UTC, as `iip_core.events` produces them. Anything else
  raises `ValueError`.
- **Determinism:** the output depends only on the readings fed in, with no clock and no
  randomness.

## How the windows stay exact

Each window keeps its readings in a deque with running sums of deviations from an *anchor*
value, the oldest reading in the window when the sums were last computed. When that reading
leaves the window, the sums are recomputed from the deque around a new anchor. Each update
therefore costs constant time on average, float error cannot accumulate over a long run, and
a constant signal has a standard deviation of exactly 0.0.

The tests compare every feature with a brute-force recomputation (`statistics.mean` and
`statistics.stdev` over the full kept history) on seeded random sequences with gaps and uneven
steps, to `1e-9`.

## Batch timing

Measured on 2026-12-23 over the full canonical Parquet, `data/raw/metropt3.parquet`
(1,516,948 readings, one machine, read-only), on the development machine:

| stage | seconds |
|---|---|
| load the Parquet and build validated `SensorEvent`s (`iip_dataset.load_parquet`, `iip_core.events.build_event`) | 155.5 |
| `compute_features` over all readings | 118.8 (about 78 µs per reading) |

332 readings started fresh: the first one and 331 gap resets. The one-off timing script read the
Parquet with `load_parquet(path, columns=["timestamp", *SENSOR_NAMES])`, built each event with
`build_event(row["timestamp"], sensors)`, then consumed `compute_features(events)`. Building the
events takes longer than the features themselves; feature 16 can account for that when it
prepares the training set.

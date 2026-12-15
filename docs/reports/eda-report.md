# MetroPT-3 exploratory analysis: time series and failure records

Written findings for M1. All figures and tables quoted here come from the
generated [time-series report](eda-timeseries.md) or the
[data profile](data-profile.md); rerun `uv run python scripts/explore_dataset.py`
and `uv run python scripts/profile_dataset.py` to regenerate them. Descriptions
of shapes and trends are read from the figures and carry no extra numbers.
New to these plots? Start with [reading the sensor figures](../concepts/reading-sensor-figures.md).

## Behaviour over time

![Hourly analog means](figures/timeseries_analog.png)

- **Duty cycle.** The compressor alternates between loading (TP2 and motor
  current high, H1 near zero) and offloading or idling (TP2 near zero, H1 near
  8-10 bar). Outside the failure windows the TP2 median is -0.012 bar and the
  `COMP` valve is active 85.37 % of the time, so the machine spends most of its
  time not compressing. The hourly means in the figure are mixtures of these
  regimes, not a steady level.
- **February looks different.** The first month has lower, smoother hourly TP2,
  motor current and oil temperature than the rest of the period. From March on,
  hourly motor current and oil temperature sit higher and vary more. Whether
  this is operational (service pattern, season) or a sensor change is not
  stated in the dataset description.
- **DV_pressure.** Non-zero hourly values appear only from March to mid-June;
  from there to the end of the period the signal stays at its near-zero level.
- **Gaps.** The ten multi-hour gaps from the profile (20.73-48.03 h) show as
  breaks in every panel. The modal step is 10 s (88.172 % of steps). Each gap
  is a hole in time, not a period of zeros.

## Correlations

![Correlation heatmap](figures/correlation.png)

- **TP3 and Reservoirs are effectively the same signal** (r = 1.000), as the
  dataset description implies ("should be close to TP3"). Keeping both adds no
  information to a model and doubles their weight in distance-based detectors.
- **The duty-cycle block is strongly collinear.** `COMP`, `MPG` and `H1` move
  together (`COMP`-`MPG` 0.985, `H1`-`COMP` 0.971), and against `TP2` and
  `DV_eletric` (`DV_eletric`-`MPG` -0.976, `TP2`-`H1` -0.961). These describe
  one state, loading versus not loading, from several angles.
- **Motor current follows the same state** (`TP2` 0.70, `COMP` -0.68) and oil
  temperature follows it more weakly (`Motor_current` 0.53).
- `LPS`, `Pressure_switch`, `Oil_level` and `Caudal_impulses` correlate weakly
  with everything (|r| ≤ 0.33).
- Pearson on 0/1 signals is the phi or point-biserial coefficient. It is a
  first look and says nothing about lagged or regime-conditional relations.

## Failure windows

The dataset PDF lists four "Air leak", "High stress" intervals. They are
transcribed verbatim in `data/reference/failure_intervals.csv`, with a `row`
key because the source numbering repeats `#1`. The times carry no timezone.
They are assumed to use the same clock as the sensor timestamps, which the data
cannot confirm.

| row | hours | coverage | what the window contains |
|---|---|---|---|
| 1 | 23.98 | 100.266 % | complete |
| 2 | 6.50 | 100.855 % | complete |
| 3 | 52.50 | 91.614 % | a break inside the window, and the 21.47 h gap starting 2020-06-07 14:19:39 cuts its last minutes |
| 4 | 4.50 | 100.123 % | complete |

Coverage above 100 % is expected. Expected rows assume a strict 10 s step,
and some steps are 9 s.

### What changes inside the windows

![Row 3 window](figures/failure_window_3.png)

All four windows show the same signature: **the compressor stops cycling and
runs loaded continuously**.

| signal | outside | inside (rows 1-4) |
|---|---|---|
| TP2 median (bar) | -0.012 | 8.146-8.932 |
| H1 median (bar) | 8.808 | -0.008 to -0.002 |
| Motor_current median (A) | 0.045 | 5.515-5.708 |
| Oil_temperature median (°C) | 62.55 | 74.23-84.6 |
| Reservoirs median (bar) | 8.98 | 8.082-8.836 |
| `COMP` active | 85.37 % | 0-2.651 % |
| `DV_eletric` active | 14.38 % | 97.35-100 % |

The normal 8-10 bar load/unload sawtooth in TP3 and Reservoirs flattens to a
level below its usual top. This fits a leak the compressor cannot outrun.
`DV_pressure` sits near 2 bar in rows 1-3 but not in row 4, and `LPS` (pressure
below 7 bar) is active 32.68 % of row 4 against 0.2999 % outside. Row 4 is
therefore the only window where pressure actually drops below the low-pressure
threshold.

[Failure window figures](eda-timeseries.md#figures) for all four rows are in the
generated report.

## Label limits

- **Positives are rare.** Rows inside any window make up 1.975 % of the data
  (29,954 of 1,516,948). That gives four events, one of them partly cut by a gap.
  This is enough to evaluate against, but not enough to train a supervised
  classifier with any confidence. This supports the unsupervised plan for
  features 16-17.
- **Unlabelled look-alikes exist.** The hourly figure shows other stretches with
  the same signature (TP2 high, H1 near zero, motor current steady) outside
  every documented window, for example in mid-March, late March, mid-April,
  mid-May and the longest in late June. They may be undocumented failures,
  legitimate long loaded runs, or maintenance. Treating every row outside the
  four windows as "normal" will therefore count some genuine detections as
  false positives.
- **Window edges are approximate.** Every window starts and ends on a whole or
  half hour (row 1 ends at 23:59). The windows mark when the problem was recorded, not when the
  signal changed. In the row 3 figure the regime change lines up with the
  window start, but a model can still flag the onset earlier or later than the
  label.
- **The source table has inconsistencies.** It numbers two rows `#1`. Row 2
  records maintenance "on 30Apr at 12:00" for a failure that starts 29 May,
  which is probably a typo for 30 May. The text is kept verbatim, and no
  maintenance time is parsed from it.

## Leakage risks and the constraints they set

These are documented here and enforced by the features that build models.

| risk | why it leaks here | constraint |
|---|---|---|
| Rolling or lag windows reaching forward | A centred or forward window at a window edge sees the failure regime before it starts | Feature 15: windows are trailing only and time-based; they reset at gaps |
| Scalers or thresholds fitted on all data | All four failures and the look-alikes would shape the "normal" statistics | Features 16-17: fit on the training split only |
| Random train/test split | Neighbouring 10 s rows are near-duplicates, so a random split puts the same episode on both sides | Features 16-17: chronological split, with the failure windows in the holdout |
| Rows adjacent to failures in training | The hours just before a window carry the onset; training on them as "normal" teaches the model to ignore it | Features 16-18: report results with a buffer around each window excluded or flagged |
| Maintenance times after failures | Recorded after the fact, and in one case inconsistent; using them as inputs reveals the answer | Features 15-18: never a model input; evaluation context only |
| TP3/Reservoirs duplication and the duty-cycle block | Not leakage, but inflates some signals in distance-based models | Feature 15: pick one of TP3/Reservoirs; feature 17 documents the choice |

# Reading the sensor figures

The plots in [`docs/reports/figures/`](../reports/figures/) are hard to read cold: seven pressure, temperature and current traces over seven months look like noise until you know what the machine is doing. This page explains what the sensors measure, what normal operation looks like, and how the air-leak failures show up. The findings themselves are in the [EDA report](../reports/eda-report.md).

## The machine in one paragraph

An electric motor drives a compressor that pushes air through a filter and a drying tower into reservoirs. The train's pneumatic systems (brakes, doors, suspension) draw from those reservoirs. The compressor does not run all the time. It **loads** until the pressure reaches its upper limit, then **offloads** or stops, and waits until consumption brings the pressure down again. That repeating fill-and-wait **duty cycle** is the main pattern in every figure.

## What each sensor tells you

The descriptions come from the dataset PDF ([full table](../reports/data-quality-report.md)).

| sensor | what it measures | while loading | while offloaded or off |
|---|---|---|---|
| `TP2` | pressure at the compressor outlet | high (about 8–10 bar) | near 0 bar |
| `H1` | pressure drop when the cyclonic filter discharges | near 0 bar | high (about 8–10 bar) |
| `TP3`, `Reservoirs` | pressure in the pneumatic panel and reservoirs, effectively the same signal | rising | slowly falling |
| `DV_pressure` | pressure drop when the drying towers discharge; zero means "under load" | — | — |
| `Motor_current` | one motor phase: about 0 A off, 4 A offloaded, 7 A under load, 9 A starting | high | about 4 A or 0 A |
| `Oil_temperature` | compressor oil temperature | rises | cools |
| `COMP`, `MPG` | air intake valve and the "start below 8.2 bar" signal; `COMP` is active when there is **no** intake | 0 | 1 |
| `DV_eletric` | outlet valve control, active under load | 1 | 0 |
| `LPS` | active when pressure falls below 7 bar | normally 0 | normally 0 |

Pairs like `TP2`/`H1` and `COMP`/`DV_eletric` are mirror images. That is why the correlation matrix shows values near ±0.96: they describe the same load/offload state from different angles.

## Walkthrough: one failure, region by region

![Row 3 failure window](../reports/figures/failure_window_3.png)

This is failure row 3 (2020-06-05 10:00 to 2020-06-07 14:30, "Air leak"), at full 10 s resolution, with two days either side. The shaded band is the documented failure window. Read it left to right.

**1. Before the window (left), normal operation.**
- `TP3` and `Reservoirs` form a dense **sawtooth** between about 8 and 10 bar: each tooth is one fill-and-wait cycle.
- `TP2` and `H1` jump between their two levels in opposite directions, many times a day.
- `Motor_current` shows three bands: 0 A (off), a band near 4 A (offloaded) and one near 6 A (loaded). The [distribution figure](#analog_distributionspng) shows the same three peaks.
- `Oil_temperature` swings up and down with each cycle.

**2. Inside the window (shaded), the air-leak signature.**
- The sawtooth **disappears**. `TP3` and `Reservoirs` flatten at about 8 bar, below the usual top of the cycle.
- `H1` stays at 0 bar for the whole window, and `TP2` stays high: the compressor never leaves the loaded state.
- `Motor_current` is a steady band around 5.5 A, with no 0 A or 4 A periods.
- `Oil_temperature` rises to a high, steady level (median 75.55 °C in this window, against 62.55 °C outside every window), because the compressor never rests.
- `DV_pressure` sits around 2 bar instead of near zero.

Put together, the compressor runs flat out and still cannot raise the pressure to its limit. Air is escaping somewhere. That is what "Air leak" looks like in the data.

**3. Gaps.** The blank stretch inside the window (around 2020-06-06 evening) and the long one after it (from 2020-06-07 14:19:39, 21.47 h) are **missing data**, not zero values. The plot deliberately breaks the line there.

**4. After the gap (right).** Data resumes on 2020-06-08 at 11:48:04. After a short irregular stretch the sawtooth is back. The failure record says "Maintenance on 8Jun at 16:00", which is after the data resumes, so the recorded time and the sensor clock may not line up exactly. See the clock assumption in [ADR-0004](../adr/0004-event-identity.md).

The [Window summaries table](../reports/eda-timeseries.md#window-summaries) puts numbers on this for all four rows. For example, `H1`'s median is 8.808 bar outside every window and between -0.008 and -0.002 bar inside them, and `Motor_current`'s median is 0.045 A outside and 5.515–5.708 A inside.

## The other figures

### timeseries_analog.png

![Hourly analog means](../reports/figures/timeseries_analog.png)

Seven months, one point per hour (the hourly mean). Red bands are the four failure windows.

- An hourly mean **mixes** loading and waiting time, so most of the plot is a noisy level, not a sawtooth. Read it for long-term changes, not for single cycles.
- Look for **flat, held** stretches: `TP2` high, `H1` at 0 and `Motor_current` high together. The red bands show this, but so do some unshaded stretches (mid-March, late March, mid-April, mid-May, and the longest in late June). These look like failures that were never labelled, and they are the main label limit in the EDA report.
- Breaks in the line are the ten multi-hour gaps (20.73–48.03 h).

### failure_window_1.png … failure_window_4.png

Same layout as the walkthrough above. Row 4 is the only window where `LPS` (pressure below 7 bar) is active for a large share of the time (32.68 %, against 0.2999 % outside).

### correlation.png

![Correlation heatmap](../reports/figures/correlation.png)

Each cell is the Pearson correlation of two sensors over all rows: red is +1 (move together), blue is −1 (mirror images), white is 0 (unrelated).

- The bright **block** of `TP2`, `H1`, `COMP`, `DV_eletric` and `MPG` is the duty cycle seen by five sensors.
- `TP3`/`Reservoirs` = 1.00: one signal measured twice.
- The last four rows (`LPS`, `Pressure_switch`, `Oil_level`, `Caudal_impulses`) are pale: they barely track the cycle.
- Correlation is not cause. It says nothing about delays: a sensor that reacts a minute later can still look unrelated here.

### analog_distributions.png

![Analog distributions](../reports/figures/analog_distributions.png)

A histogram per sensor: how many rows have each value.

- **The y-axis is logarithmic.** Each grid line is ten times the one below, so a bar that looks only a little shorter can hold far fewer rows. Without the log scale, the tall spike at 0 would hide everything else.
- Two or three **separate humps** mean the sensor has distinct operating states, not one "normal" value. `Motor_current` shows peaks near 0 A, near 4 A and near 6 A, matching off, offloaded and loaded.
- This is why simple "too far from the average" outlier rules fail here. The data quality report explains this under the IQR fences.

### digital_on_share.png

One bar per digital sensor: the share of rows where it is 1. For example, `COMP` is active in 83.696 % of rows, so the compressor spends most of the time *not* taking in air. `LPS` is active in only 0.342 % of rows: low pressure is rare.

## Common traps

| trap | what is really going on |
|---|---|
| A blank stretch or a straight connecting line | Missing data (a gap). Never read it as zero. |
| Slightly negative pressures (e.g. `TP2` -0.012 bar) | Normal sensor offset near zero, not bad data. |
| A noisy hourly plot | Averages of loading and waiting time. Zoom in (failure-window figures) to see cycles. |
| A histogram bar that looks small | The axis is logarithmic, so it may hold thousands of rows. |
| "The failure starts exactly at the shaded edge" | Window times are recorded on whole or half hours, so they are approximate. Shaded times also assume the failure records and sensors use the same clock. |
| Unshaded regions are healthy | Some unshaded stretches carry the same signature as the failures. Absence of a label is not proof of normal operation. |

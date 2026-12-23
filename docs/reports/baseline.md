# Statistical baseline detector

> **Generated file.** Regenerate with `uv run python scripts/baseline_detector.py`.
> Code: `ml/src/iip_ml/baseline.py` (feature 16).

## Data and split

Source: `data/raw/metropt3.parquet`, 1,516,948 scored readings. Failure windows: `data/reference/failure_intervals.csv`.

The training split ends 7 days before the earliest documented failure start, so every failure window and its run-up are in the holdout. Boundary: **2020-04-11 00:00:00** (first holdout instant).

| split | readings | time range |
|---|---|---|
| training | 515,619 | 2020-02-01 00:00:00 to 2020-04-10 23:59:50 |
| holdout | 1,001,329 | 2020-04-11 00:00:00 to 2020-09-01 03:59:50 |

## Method

Parameters are fitted separately for each compressor state, the reading's own `comp` value (0 = running, 1 = idle). The compressor is idle most of the time, so a single set of parameters would describe the idle state only and score every switch-on as extreme. For each kept analog feature (`iip_core.features`), on training readings of that state only: the median and the scale = 1.4826 * MAD (median absolute deviation). Per reading, with its own state's parameters, `z = |x - median| / scale`; the score is the largest z over the kept features, ignoring missing values, and the top feature is the one that gave it. Digital features are not scored.

Threshold: the 99.5th percentile of the training scores, **16912.1**. A reading is flagged when its score is above it.

## Parameters

### Running (comp 0)

Fitted on 59,849 training readings.

| feature | median | scale |
|---|---|---|
| `tp2_lag_1` | 9.085 | 0.947381 |
| `tp2_diff_1` | 0.19 | 0.257972 |
| `tp2_rate_1` | 0.0192 | 0.0260938 |
| `tp2_mean_60s` | 8.59833 | 1.35079 |
| `tp2_std_60s` | 0.881468 | 0.769473 |
| `tp2_mean_300s` | 2.78548 | 2.67499 |
| `tp2_std_300s` | 2.94441 | 2.14801 |
| `tp3_lag_1` | 8.984 | 0.81543 |
| `tp3_diff_1` | 0.114 | 0.151225 |
| `tp3_rate_1` | 0.0116 | 0.015419 |
| `tp3_mean_60s` | 8.69 | 0.731557 |
| `tp3_std_60s` | 0.194989 | 0.250257 |
| `tp3_mean_300s` | 8.45684 | 0.276911 |
| `tp3_std_300s` | 0.207485 | 0.26723 |
| `h1_lag_1` | -0.012 | 0.0059304 |
| `h1_diff_1` | 0 | 0.0029652 |
| `h1_rate_1` | 0 | 0.00029652 |
| `h1_mean_60s` | -0.0102857 | 0.0080484 |
| `h1_std_60s` | 0.00279455 | 0.00293267 |
| `h1_mean_300s` | 5.54477 | 2.48053 |
| `h1_std_300s` | 3.04699 | 1.46834 |
| `dv_pressure_lag_1` | -0.02 | 0.0059304 |
| `dv_pressure_diff_1` | 0 | 0.0029652 |
| `dv_pressure_rate_1` | 0 | 0.00029652 |
| `dv_pressure_mean_60s` | -0.0196667 | 0.0069188 |
| `dv_pressure_std_60s` | 0.00106904 | 0.000464226 |
| `dv_pressure_mean_300s` | -0.0196774 | 0.00679126 |
| `dv_pressure_std_300s` | 0.00111683 | 0.000449187 |
| `reservoirs_lag_1` | 8.982 | 0.81543 |
| `reservoirs_diff_1` | 0.114 | 0.151225 |
| `reservoirs_rate_1` | 0.0114 | 0.0151225 |
| `reservoirs_mean_60s` | 8.69086 | 0.731134 |
| `reservoirs_std_60s` | 0.194217 | 0.249904 |
| `reservoirs_mean_300s` | 8.4569 | 0.275955 |
| `reservoirs_std_300s` | 0.206808 | 0.266355 |
| `oil_temperature_lag_1` | 61.35 | 10.5635 |
| `oil_temperature_diff_1` | 0.175 | 0.407715 |
| `oil_temperature_rate_1` | 0.0175 | 0.0407715 |
| `oil_temperature_mean_60s` | 60.1786 | 9.40745 |
| `oil_temperature_std_60s` | 0.223806 | 0.22852 |
| `oil_temperature_mean_300s` | 58.3976 | 7.03159 |
| `oil_temperature_std_300s` | 0.425315 | 0.382409 |
| `motor_current_lag_1` | 5.8825 | 0.266868 |
| `motor_current_diff_1` | 0.055 | 0.151967 |
| `motor_current_rate_1` | 0.0055 | 0.0155673 |
| `motor_current_mean_60s` | 5.73821 | 0.362796 |
| `motor_current_std_60s` | 0.21258 | 0.179868 |
| `motor_current_mean_300s` | 2.08879 | 1.97808 |
| `motor_current_std_300s` | 1.93992 | 1.30992 |

### Idle (comp 1)

Fitted on 455,770 training readings.

| feature | median | scale |
|---|---|---|
| `tp2_lag_1` | -0.012 | 0.0029652 |
| `tp2_mean_60s` | -0.0126667 | 0.0024004 |
| `tp2_std_60s` | 0.0010328 | 0.000320685 |
| `tp2_mean_300s` | -0.012 | 0.0029652 |
| `tp2_std_300s` | 0.00112833 | 0.000304669 |
| `tp3_lag_1` | 8.984 | 0.702752 |
| `tp3_diff_1` | -0.01 | 0.0059304 |
| `tp3_rate_1` | -0.001 | 0.00059304 |
| `tp3_mean_60s` | 9.00733 | 0.705223 |
| `tp3_std_60s` | 0.022999 | 0.0107407 |
| `tp3_mean_300s` | 9.0689 | 0.580701 |
| `tp3_std_300s` | 0.114929 | 0.0563231 |
| `h1_lag_1` | 8.956 | 0.699787 |
| `h1_diff_1` | -0.01 | 0.0059304 |
| `h1_rate_1` | -0.001 | 0.00059304 |
| `h1_mean_60s` | 8.92133 | 0.691386 |
| `h1_std_60s` | 0.0229928 | 0.0107732 |
| `h1_mean_300s` | 8.79852 | 0.675492 |
| `h1_std_300s` | 0.115488 | 0.0596747 |
| `dv_pressure_lag_1` | -0.022 | 0.0029652 |
| `dv_pressure_mean_60s` | -0.0217143 | 0.0033888 |
| `dv_pressure_std_60s` | 0.0009759 | 0.000236332 |
| `dv_pressure_mean_300s` | -0.0212258 | 0.00392172 |
| `dv_pressure_std_300s` | 0.000990275 | 0.000193332 |
| `reservoirs_lag_1` | 8.986 | 0.702752 |
| `reservoirs_diff_1` | -0.01 | 0.0059304 |
| `reservoirs_rate_1` | -0.001 | 0.00059304 |
| `reservoirs_mean_60s` | 9.00829 | 0.704659 |
| `reservoirs_std_60s` | 0.0229928 | 0.0107142 |
| `reservoirs_mean_300s` | 9.06955 | 0.580031 |
| `reservoirs_std_300s` | 0.11473 | 0.0561242 |
| `oil_temperature_lag_1` | 58.05 | 4.48487 |
| `oil_temperature_diff_1` | -0.05 | 0.111195 |
| `oil_temperature_rate_1` | -0.005 | 0.0111195 |
| `oil_temperature_mean_60s` | 58.1083 | 4.53429 |
| `oil_temperature_std_60s` | 0.122134 | 0.0836802 |
| `oil_temperature_mean_300s` | 58.3621 | 4.62673 |
| `oil_temperature_std_300s` | 0.601317 | 0.548353 |
| `motor_current_lag_1` | 0.0425 | 0.007413 |
| `motor_current_diff_1` | 0 | 0.0037065 |
| `motor_current_rate_1` | 0 | 0.00037065 |
| `motor_current_mean_60s` | 0.0421429 | 0.0068835 |
| `motor_current_std_60s` | 0.00129099 | 0.00191403 |
| `motor_current_mean_300s` | 0.0445968 | 0.014826 |
| `motor_current_std_300s` | 0.00156404 | 0.00231885 |

Excluded analog features:

| feature | reason |
|---|---|
| `tp2_diff_1` | zero MAD |
| `tp2_rate_1` | zero MAD |
| `dv_pressure_diff_1` | zero MAD |
| `dv_pressure_rate_1` | zero MAD |

## Flag rates

Failure windows are compared on the sensor clock; a window's end is inclusive. The 7-day run-up rows leave out readings inside any failure window.

| readings group | readings | flagged | rate | no score |
|---|---|---|---|---|
| training | 515,619 | 2,579 | 0.500 % | 0 |
| holdout, all | 1,001,329 | 8,433 | 0.842 % | 0 |
| training, running (comp 0) | 59,849 | 0 | 0.000 % | 0 |
| holdout, running (comp 0) | 187,479 | 0 | 0.000 % | 0 |
| training, idle (comp 1) | 455,770 | 2,579 | 0.566 % | 0 |
| holdout, idle (comp 1) | 813,850 | 8,433 | 1.036 % | 0 |
| holdout, inside window 1 | 8,657 | 0 | 0.000 % | 0 |
| holdout, inside window 2 | 2,360 | 2 | 0.085 % | 0 |
| holdout, inside window 3 | 17,315 | 0 | 0.000 % | 0 |
| holdout, inside window 4 | 1,622 | 1 | 0.062 % | 0 |
| holdout, 7 days before window 1 | 46,945 | 158 | 0.337 % | 0 |
| holdout, 7 days before window 2 | 43,993 | 354 | 0.805 % | 0 |
| holdout, 7 days before window 3 | 52,613 | 394 | 0.749 % | 0 |
| holdout, 7 days before window 4 | 44,906 | 657 | 1.463 % | 0 |
| holdout, rest | 787,821 | 6,909 | 0.877 % | 0 |

## Top features among flagged holdout readings

| feature | flagged readings |
|---|---|
| `tp2_std_60s` | 8,359 |
| `tp2_std_300s` | 74 |

## Limits

- No labels are used for fitting: the failure windows are evaluation context only.
- **Compressor switches dominate.** 11,012 of 11,012 flagged readings (100.000 %) are within 300 s of a change of `comp`, against 33.878 % of all readings. The lag, difference and window features of such a reading span both states, and the idle state's spread is tiny, so a few running values give a z in the thousands. Fitting per state moves this artefact from switch-ons to switch-offs but does not remove it. The ML features and models (feature 17) need to handle switches; this baseline is kept as the simple reference they must beat.
- The threshold flags about 0.5 % of training readings by construction.
- A fuller evaluation against the failure periods, and the comparison with the ML models, follow in feature 18.

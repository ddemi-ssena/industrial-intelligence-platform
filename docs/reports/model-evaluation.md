# Model evaluation

> **Generated file.** Regenerate with `uv run python scripts/evaluate_models.py`.
> Code: `ml/src/iip_ml/evaluation.py`, `evaluation_report.py` (feature 18). Inputs: `data/processed/baseline_scores.parquet` (feature 16) and `data/processed/anomaly_scores.parquet` (feature 17b).

## Read this first

- **The champion was selected on these holdout windows** (docs/reports/anomaly-models.md). Its window numbers here are not an independent test.
- **Only 4 documented events.** One window moves a detection count by a whole event; no significance test is meaningful at this size.
- **Unlabelled look-alikes exist** outside the windows (docs/reports/eda-report.md), so some "false positives" may be real.
- **Window edges are approximate**: they mark when a problem was recorded, not when the signal changed.
- **The ML models never flag a transition** (compressor state held for less than 300 s); the baseline does.

## Data

| split | readings |
|---|---|
| training | 515,619 |
| holdout | 1,001,329 |
| holdout, steady | 625,864 |

## Conclusions

- Isolation Forest (champion) has the lowest clean false-positive rate, 0.798 % of scored readings (67 alert episodes outside the windows).
- Baseline (robust z) detected 2 of 4 windows; earliest first flag -6d 23h 57m.
- Isolation Forest (champion) detected 4 of 4 windows; earliest first flag -6d 20h 40m.
- LOF detected 4 of 4 windows; earliest first flag -6d 23h 25m.

## Anomaly distribution

![Daily holdout flag rate per model](figures/evaluation_daily_flags.png)

![Score distributions](figures/evaluation_score_distributions.png)

Score quantiles over scored readings (scores are not comparable across models):

| model | split | q0 | q1 | q50 | q90 | q99 | q99.9 | q100 |
|---|---|---|---|---|---|---|---|---|
| Baseline (robust z) | training | 0.4677 | 0.91 | 113.3 | 1.484e+04 | 1.635e+04 | 1.755e+04 | 2.421e+04 |
| Baseline (robust z) | holdout | 0.4497 | 0.9134 | 546.2 | 1.546e+04 | 1.681e+04 | 1.775e+04 | 1.886e+04 |
| Isolation Forest (champion) | training | 0.341 | 0.3502 | 0.3856 | 0.4693 | 0.69 | 0.7138 | 0.7638 |
| Isolation Forest (champion) | holdout | 0.3416 | 0.3507 | 0.4064 | 0.607 | 0.7053 | 0.7176 | 0.7609 |
| LOF | training | 0.935 | 0.9711 | 1.055 | 1.247 | 1.655 | 5.484 | 602.8 |
| LOF | holdout | 0.9395 | 0.9809 | 1.198 | 2.655 | 4.766 | 6.581 | 606.8 |

Flag rates over scored readings:

| model | training | holdout | holdout, running (comp 0) | holdout, idle (comp 1) |
|---|---|---|---|---|
| Baseline (robust z) | 0.500 % (2,579) | 0.842 % (8,433) | 0.000 % (0) | 1.036 % (8,433) |
| Isolation Forest (champion) | 0.500 % (1,864) | 1.838 % (11,503) | 16.296 % (11,503) | 0.000 % (0) |
| LOF | 0.500 % (1,864) | 11.958 % (74,838) | 95.828 % (67,641) | 1.296 % (7,197) |

Holdout flag rate per calendar month:

| model | 2020-04 | 2020-05 | 2020-06 | 2020-07 | 2020-08 | 2020-09 |
|---|---|---|---|---|---|---|
| Baseline (robust z) | 0.453 % | 0.728 % | 0.802 % | 1.039 % | 1.020 % | 0.566 % |
| Isolation Forest (champion) | 3.166 % | 2.821 % | 3.168 % | 0.180 % | 0.066 % | 0.000 % |
| LOF | 14.644 % | 12.977 % | 26.587 % | 3.533 % | 1.377 % | 0.000 % |

## False-positive risk

Clean holdout: readings outside every window and outside the 7 days before each. An **alert episode** joins flags at most 300 s apart, which is what an operator would see as one alert.

| model | clean scored | clean flagged | false-positive rate | episodes | episodes per day | holdout flags within 300 s of a switch |
|---|---|---|---|---|---|---|
| Baseline (robust z) | 787,821 | 6,909 | 0.877 % | 4,497 | 39.80 | 100.000 % (8,433) |
| Isolation Forest (champion) | 494,468 | 3,945 | 0.798 % | 67 | 0.59 | 0.000 % (0) |
| LOF | 494,468 | 40,039 | 8.097 % | 1,986 | 17.58 | 0.000 % (0) |

Longest false-positive episodes, Baseline (robust z):

| start | end | readings |
|---|---|---|
| 2020-08-14 12:01:55 | 2020-08-14 12:02:55 | 7 |
| 2020-08-23 23:22:18 | 2020-08-23 23:24:47 | 7 |
| 2020-06-17 11:23:06 | 2020-06-17 11:23:56 | 6 |
| 2020-07-03 02:16:14 | 2020-07-03 02:17:04 | 6 |
| 2020-08-15 01:22:26 | 2020-08-15 01:23:36 | 6 |
| 2020-05-17 05:52:41 | 2020-05-17 05:55:00 | 5 |
| 2020-05-14 04:37:01 | 2020-05-14 04:37:21 | 3 |
| 2020-05-22 12:46:54 | 2020-05-22 12:47:14 | 3 |
| 2020-06-30 15:33:33 | 2020-06-30 15:33:52 | 3 |
| 2020-07-17 13:20:44 | 2020-07-17 13:21:04 | 3 |

Longest false-positive episodes, Isolation Forest (champion):

| start | end | readings |
|---|---|---|
| 2020-05-19 22:27:24 | 2020-05-20 10:40:17 | 1,185 |
| 2020-05-20 10:45:55 | 2020-05-20 19:48:20 | 868 |
| 2020-05-13 16:35:03 | 2020-05-14 00:48:23 | 637 |
| 2020-05-13 14:52:08 | 2020-05-13 16:28:56 | 144 |
| 2020-04-18 23:59:06 | 2020-04-19 01:55:36 | 113 |
| 2020-05-13 13:49:11 | 2020-05-13 14:46:31 | 102 |
| 2020-06-08 12:06:04 | 2020-06-08 13:06:22 | 98 |
| 2020-04-29 03:30:36 | 2020-04-29 04:02:09 | 94 |
| 2020-05-10 22:54:05 | 2020-05-10 23:13:15 | 72 |
| 2020-05-19 10:10:57 | 2020-05-19 10:51:35 | 72 |

Longest false-positive episodes, LOF:

| start | end | readings |
|---|---|---|
| 2020-06-22 15:10:49 | 2020-06-25 05:08:35 | 18,488 |
| 2020-05-19 22:27:24 | 2020-05-20 19:48:20 | 7,750 |
| 2020-05-13 13:49:11 | 2020-05-14 00:56:48 | 4,040 |
| 2020-04-18 23:59:06 | 2020-04-19 01:55:36 | 690 |
| 2020-06-08 11:53:21 | 2020-06-08 13:07:12 | 448 |
| 2020-05-19 01:55:18 | 2020-05-19 02:40:33 | 275 |
| 2020-07-31 01:24:18 | 2020-07-31 02:09:04 | 272 |
| 2020-07-17 04:41:40 | 2020-07-17 05:20:41 | 211 |
| 2020-04-25 00:39:28 | 2020-04-25 01:10:51 | 191 |
| 2020-04-29 03:30:36 | 2020-04-29 04:02:09 | 162 |

## Failure periods

Lead time: the first flag in the 7-day run-up or the window, minus the window start; negative means before the start. Lift: the run-up flag rate over the model's clean holdout rate.

| model | window | detected | flagged inside | lead time | run-up rate | lift |
|---|---|---|---|---|---|---|
| Baseline (robust z) | 1 | no | 0.000 % (0 of 8,657) | -6d 23h 57m | 0.337 % | 0.38 |
| Baseline (robust z) | 2 | yes | 0.085 % (2 of 2,360) | -6d 22h 31m | 0.805 % | 0.92 |
| Baseline (robust z) | 3 | no | 0.000 % (0 of 17,315) | -6d 23h 39m | 0.749 % | 0.85 |
| Baseline (robust z) | 4 | yes | 0.062 % (1 of 1,622) | -6d 23h 1m | 1.463 % | 1.67 |
| Isolation Forest (champion) | 1 | yes | 17.868 % (1,525 of 8,535) | -6d 19h 7m | 3.267 % | 4.09 |
| Isolation Forest (champion) | 2 | yes | 18.112 % (424 of 2,341) | -6d 13h 42m | 0.775 % | 0.97 |
| Isolation Forest (champion) | 3 | yes | 23.613 % (4,074 of 17,253) | -6d 10h 38m | 0.724 % | 0.91 |
| Isolation Forest (champion) | 4 | yes | 3.019 % (47 of 1,557) | -6d 20h 40m | 0.328 % | 0.41 |
| LOF | 1 | yes | 95.185 % (8,124 of 8,535) | -6d 23h 25m | 11.741 % | 1.45 |
| LOF | 2 | yes | 96.027 % (2,248 of 2,341) | -6d 20h 8m | 1.972 % | 0.24 |
| LOF | 3 | yes | 99.855 % (17,228 of 17,253) | -6d 22h 11m | 2.915 % | 0.36 |
| LOF | 4 | yes | 90.366 % (1,407 of 1,557) | -6d 21h 51m | 3.536 % | 0.44 |

## Consistency between models

On holdout readings that every model scored. Overlap: the share of one model's flags that the other also flags.

| pair | readings | both flag | Jaccard | overlap a in b | overlap b in a | Spearman |
|---|---|---|---|---|---|---|
| Baseline (robust z) / Isolation Forest (champion) | 625,864 | 0 | 0.000 | undefined | 0.000 % | 0.603 |
| Baseline (robust z) / LOF | 625,864 | 0 | 0.000 | undefined | 0.000 % | 0.076 |
| Isolation Forest (champion) / LOF | 625,864 | 10,245 | 0.135 | 89.064 % | 13.690 % | 0.445 |

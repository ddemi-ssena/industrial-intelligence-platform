# Anomaly models and champion

> **Generated file.** Regenerate with `uv run --env-file .env python scripts/train_anomaly_models.py`.
> Code: `ml/src/iip_ml/anomaly.py`, `anomaly_model.py`, `anomaly_tracking.py` (feature 17b).

## Champion

**Isolation Forest**, `models:/iip_anomaly_detector@champion` = version 1 (experiment `iip_anomaly`).

Rule: the higher event recall wins; on a tie, the lower false-positive rate; on a further tie, Isolation Forest. **The rule looks at the holdout's failure windows**, so the holdout is not untouched evaluation data any more; feature 18 reports on it with that caveat.

## Data and split

Source: `data/raw/metropt3.parquet`. Failure windows: `data/reference/failure_intervals.csv`. The training split ends 7 days before the earliest failure start (the baseline's split): first holdout instant **2020-04-11 00:00:00**.

A reading is **steady** when its compressor state has held for at least 300 s (`comp_age_s`, `iip_core.features`), the longest feature window. Only steady readings are fitted on and can be flagged; the rest are `transition` and get no score.

| split | readings | steady | steady share |
|---|---|---|---|
| training | 515,619 | 372,614 | 72.265 % |
| holdout | 1,001,329 | 625,864 | 62.503 % |

## Inputs and models

50 inputs: the lag, difference, rate and 60 s / 300 s window features of every analog sensor except Reservoirs, which duplicates TP3, plus the eight digital sensors. A `RobustScaler` fitted on steady training rows comes first. The score is `-score_samples`, so higher is more anomalous, and the threshold is the 99.5th percentile of the steady training scores.

| model | settings | fitted on | threshold |
|---|---|---|---|
| Isolation Forest | n_estimators=200, random_state=0 | 372,614 steady training readings | 0.699719 |
| Local Outlier Factor | n_neighbors=20, novelty=1, max_train_rows=50000 | 372,614 steady training readings (every k-th row as the LOF reference set) | 2.03604 |

## Selection metrics

Event recall: windows with at least one flagged holdout reading inside them (end inclusive). False-positive rate: flagged over scored holdout readings outside every window and outside the 7 days before each window.

| model | version | window 1 | window 2 | window 3 | window 4 | event recall | false-positive rate | training flag rate | holdout flag rate |
|---|---|---|---|---|---|---|---|---|---|
| Isolation Forest (champion) | 1 | detected | detected | detected | detected | 100.000 % | 0.798 % | 0.500 % | 1.838 % |
| Local Outlier Factor | 2 | detected | detected | detected | detected | 100.000 % | 8.097 % | 0.500 % | 11.958 % |

Flag rates are over scored readings of each split.

## Limits

- Four failure windows decide the champion, so one window moves event recall by 25 points.
- Transitions are never flagged. A fault that only shows while the compressor switches is invisible to these models.
- Unlabelled look-alikes outside the windows (docs/reports/eda-report.md) count as false positives.
- The full evaluation (distributions, consistency, the baseline comparison) is feature 18.

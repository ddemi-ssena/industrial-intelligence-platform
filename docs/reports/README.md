# Reports

| Report | What it covers |
|---|---|
| [Data quality report](data-quality-report.md) | Written findings on MetroPT-3 and what they mean for later features (M1) |
| [Data profile](data-profile.md) | Generated tables and figures behind the data quality report |
| [EDA report](eda-report.md) | Written findings on behaviour over time, correlations, failure windows, label limits and leakage risks (M1) |
| [Time series and failure records](eda-timeseries.md) | Generated tables and figures behind the EDA report |
| [Event identity evidence](event-identity.md) | Generated ADR-0004 measurements: timestamp format, collisions, DST date, ID uniqueness |
| [Resource usage](resources.md) | Memory budget and measurements per milestone |
| [Consumer throughput](throughput.md) | Measured messages per second of the processor and the scorer (M6) |
| [Time series delete spike](timeseries-delete-spike.md) | Generated ADR-0002 measurement: deleting individual reading copies from a time series collection (M2) |
| [Statistical baseline detector](baseline.md) | Generated feature 16 results: chronological split, per-state robust z parameters, flag rates in and around the failure windows (M4) |
| [Anomaly models and champion](anomaly-models.md) | Generated feature 17b results: Isolation Forest and LOF on steady readings, selection metrics on the failure windows, the `@champion` version (M4) |
| [Model evaluation](model-evaluation.md) | Generated feature 18 comparison of the baseline, Isolation Forest and LOF: score distributions, clean false-positive rate and alert episodes, lead time and lift per failure window, agreement between models (M4) |

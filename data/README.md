# data/

Raw and intermediate data are **not committed** (see `.gitignore`).

- `reference/` — small, versioned reference files (dataset manifest with SHA-256, failure intervals). Added in M1.
- `raw/` — `metropt3.csv` (downloaded from UCI and verified against `reference/dataset_manifest.json`) and `metropt3.parquet` (typed copy, same rows and order). Produced by `uv run python scripts/download_dataset.py`; rerunning skips stages that are already current. `--accept-new` re-pins the checksum if UCI publishes a new file: review that manifest diff before committing it.
- `processed/` — `baseline_scores.parquet` and `anomaly_scores.parquet`, the model scores of every reading. Written by `scripts/baseline_detector.py` and `scripts/train_anomaly_models.py`, read by `scripts/evaluate_models.py`.

# data/

Raw and intermediate data are **not committed** (see `.gitignore`).

- `reference/` — small, versioned reference files (dataset manifest with SHA-256, failure intervals). Added in M1.
- `raw/` — downloaded MetroPT-3 CSV (M1, `scripts/download_dataset.py`).
- `interim/` — canonical dataset with deterministic event IDs (M1, `scripts/canonicalize_dataset.py`).

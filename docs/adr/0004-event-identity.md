# ADR-0004: Deterministic event identity for MetroPT-3 readings

- **Status:** Proposed. **The final ID strategy is selected at the M1 decision gate** from measured evidence.
- **Date:** 2026-12-15

## Context

Deduplication (ADR-0002) only works if the same logical reading always receives the same `event_id`: across repeated downloads, replays, sorting, filtering and partial replays.

Facts from the UCI dataset page (read 2026-12-15):

- One file, `MetroPT3(AirCompressor).csv` (208.2 MB), with 1,516,948 rows covering Feb–Aug 2020.
- An `index` column (role: ID) and a `timestamp` column.
- No timezone is stated.
- The sampling rate is stated as both "1 Hz" and "0.1 Hz". The average spacing (~12 s) suggests ~0.1 Hz with gaps.
- Failure information is published only as a table on the web page, not in the CSV.
- Duplicates and versioning are not discussed.

## Decision (framework; the case is chosen in M1)

**1. Pin the dataset version.** `data/reference/dataset_manifest.json` stores the file's SHA-256. The download script refuses unknown checksums unless explicitly told to accept a new version.

**2. Measure, then decide.** On the full pinned file, M1 measures:
1. timestamp precision;
2. whether the file is sorted by timestamp, and whether `index` is contiguous;
3. same-timestamp group counts and sizes;
4. per group: exact duplicate vs differing values, and adjacency in `index`;
5. the inter-row time-delta distribution, and the DST-like gap around 2020-03-29.

**3. Decision rules:**

| Case | Finding | `event_id` |
|---|---|---|
| G0 | No same-timestamp groups | `H(dataset \| machine \| ts)` |
| G1 | Groups exist, all identical, adjacent | as G0; copies collapse and are counted as `exact_duplicate` |
| G2 | Groups with differing values in a regular sub-second pattern (legitimate samples whose timestamps were truncated) | `H(dataset \| machine \| ts \| occurrence)`, where `occurrence` is the rank by `index` within the group |
| G3 | Groups with differing values in an irregular, glitch-like pattern | as G0 for the lowest-`index` row; the others are quarantined as `conflicting_duplicate` |

- `H` = SHA-256, truncated to 32 hex characters, prefixed `mp3-`.
- `ts` = the **literal source timestamp string**, normalized lexically. It is never converted through timezones or floats, so the ID doesn't depend on timezone interpretation.

**4. Canonicalization pass.**
- `occurrence` and "lowest `index` wins" depend on which rows are present, so they are **computed once over the full pinned file**, never at replay time.
- `scripts/canonicalize_dataset.py` writes `data/interim/metropt3_canonical.parquet`, holding `event_id`, `source_row`, `occurrence` and `dq_flag`.
- The producer only reads this file and never recomputes IDs. Filtering happens after canonicalization.

**Rejected:**
- *`index` in every ID.* Exact duplicate rows would get different IDs and escape deduplication.
- *A content hash of the sensor values.* Legitimate readings with identical values (common for digital signals) would merge, and it confuses *which* reading with *what* it measured.

## Consequences

- IDs are a property of the dataset version, not of a run: stable under shuffle, filter, subset and replay. Property tests and golden IDs enforce this.
- If UCI changes the file, re-canonicalization produces an ID diff report that must be reviewed.

## Plain-language summary

An event ID is a passport number for one reading. It must be the same no matter how often, in what order, or which part of the file you read. We compute every row's passport once over the whole file, save it, and the producer simply copies it, so no replay can ever change it.

## How to explain this in an interview

> "Identity is derived from the logical reading, meaning the dataset, machine and literal source timestamp, not from file position. Any tie-breaking that depends on neighbouring rows is materialized once over the checksum-pinned file, so IDs are invariant under sorting, filtering and replay.
> I chose the collision strategy from measured evidence rather than assuming."

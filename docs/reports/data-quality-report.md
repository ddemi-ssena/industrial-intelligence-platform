# MetroPT-3 data quality report

Interpretation of the generated [data profile](data-profile.md) (regenerate with
`uv run python scripts/profile_dataset.py`). Every number below comes from that
file, profiled over the checksum-pinned CSV
(`db30ccb4ea402e3c8bf2c99db06e288d4f2a772f6928f9dbe26a920d69793e24`). Sensor
descriptions and units come from `Data Description_Metro.pdf` in the UCI archive.

## Summary

- **1,516,948 rows, 15 sensors, 2020-02-01 00:00:00 to 2020-09-01 03:59:50.**
- **Structurally clean:** no missing values, no duplicate rows, no repeated
  timestamps, no repeated `index` values, rows already in time order.
- **Not 1 Hz.** The documentation says 15,169,480 points logged at 1 Hz. The
  file has exactly one tenth of that: `index` always steps by 10, and the most
  common time step is 10 s (88.172 % of steps; p01 9 s, p99 12 s). The CSV is a
  1-in-10 subsample of the 1 Hz log.
- **Gaps:** ten gaps between consecutive rows last 20.73 h to 48.03 h; the
  longest runs from 2020-04-25 01:10:51 to 2020-04-27 01:12:49.
- **Regime-driven distributions.** Pressures and motor current are bimodal
  (compressor off or offloaded vs. loaded), so global IQR "outliers" mostly
  measure the operating regime, not bad data.

## Variables

| column | kind | unit | description (from the dataset PDF) |
|---|---|---|---|
| TP2 | analog | bar | Pressure on the compressor |
| TP3 | analog | bar | Pressure generated at the pneumatic panel |
| H1 | analog | bar | Pressure drop when the cyclonic separator filter discharges |
| DV_pressure | analog | bar | Pressure drop when the towers discharge the air dryers; zero means operating under load |
| Reservoirs | analog | bar | Downstream reservoir pressure; should be close to TP3 |
| Oil_temperature | analog | °C | Oil temperature on the compressor |
| Motor_current | analog | A | One phase of the motor; about 0 A off, 4 A offloaded, 7 A under load, 9 A starting |
| COMP | digital | - | Air intake valve; active when there is no air intake |
| DV_eletric | digital | - | Outlet valve control; active when running under load |
| Towers | digital | - | Active means drying tower two is in use |
| MPG | digital | - | Starts the compressor under load below 8.2 bar |
| LPS | digital | - | Active when pressure drops below 7 bar |
| Pressure_switch | digital | - | Detects discharge in the air-drying towers |
| Oil_level | digital | - | Active when the oil level is below the expected value |
| Caudal_impulses | digital | - | Pulse count of air flowing from the APU to the reservoirs |

Columns keep their source spelling (`DV_eletric`, `Caudal_impulses`). The CSV's
first column has an empty header; the loader names it `index`. Digital signals
are stored as `0.0`/`1.0` floats and take no other value.

## Findings

### Structure and identity

1. **No missing values** in any of the 18 loaded columns.
2. **No duplicates:** 0 rows identical to an earlier row, 0 rows sharing a
   timestamp, 0 repeated `index` values.
3. **Ordered:** `timestamp_parsed` and `index` are non-decreasing; time never
   goes backwards.
4. **Timestamps** are all `YYYY-MM-DD HH:MM:SS` with whole-second precision and
   no timezone. They are kept as literal strings plus a naive parsed copy.
5. The data runs to 2020-09-01 03:59:50, slightly past the "February to August
   2020" the PDF states.

### Sampling and gaps

6. The time step is mostly 10 s, with 9 s and 12 s at the p01 and p99 edges,
   consistent with keeping every 10th reading of a 1 Hz log whose timestamps
   are rounded to whole seconds.
7. Long gaps exist where nothing was logged. The ten largest last between
   20.73 h and 48.03 h. Downtime or logging outages are not distinguished in
   the data.

### Sensor behaviour

8. **TP2** has a median of -0.012 bar and its IQR fences (-0.02 to -0.004 bar)
   sit inside the near-zero mode: 1,275,474 rows are slightly negative and
   269,592 (17.772 %) fall "outside" the fences, which is the loaded regime
   (maximum 10.68 bar), not error.
9. **DV_pressure** has a median of -0.02 bar; 1,444,001 rows are slightly
   negative. The PDF says zero means operating under load, so values around
   -0.02 bar look like a sensor offset around zero. One isolated reading near
   9.844 bar (the maximum) stands out in the histogram.
10. **H1** is bimodal (near 0 and 8-10 bar); 237,996 rows are negative and
    241,327 (15.909 %) lie outside the IQR fences.
11. **TP3 and Reservoirs** have near-identical statistics (both mean 8.985 bar,
    median 8.96 bar, maximum 10.3 bar), as the PDF expects.
12. **Oil_temperature** ranges from 15.4 °C to 89.05 °C (median 62.7 °C);
    5,194 rows (0.342 %) are outside the IQR fences.
13. **Motor_current** has a median of 0.045 A and a 75th percentile of 3.808 A:
    the motor is near 0 A in more than half of the rows. Nothing falls outside
    its IQR fences; the maximum is 9.295 A.
14. **COMP** (83.696 % active) and **MPG** (83.266 % active) behave alike, as
    the PDF says COMP follows MPG. **DV_eletric**, active under load, is on in
    16.061 % of rows.
15. **LPS** (pressure below 7 bar) is active in 0.342 % of rows (5,188).
16. **Oil_level** is active in 90.416 % of rows although the PDF describes the
    active state as "oil below expected". **Pressure_switch** is active in
    99.144 % and **Caudal_impulses** in 93.711 %. These shares are hard to square
    with the descriptions and are recorded as open points, not reinterpreted.

## Consequences for later features

| feature | consequence |
|---|---|
| 3 - time-series and failure records | Done: see the [EDA report](eda-report.md). The PDF table is kept verbatim in `data/reference/failure_intervals.csv` with a `row` key, since it numbers two rows `#1` and lists maintenance on 30 Apr for a failure starting 29 May. |
| 4 - event identity | Done: measured case G0 in [event identity evidence](event-identity.md), including the 2020-03-29 check (no missing hour). [ADR-0004](../adr/0004-event-identity.md) is accepted and the event contract is in [`docs/event-schema.md`](../event-schema.md). |
| 6 - processor validation | Do not reject slightly negative pressures; they are normal near-zero readings. Digital fields must be `0.0` or `1.0`. Missing-value and duplicate paths cannot be exercised by replaying this file and need synthetic tests. |
| 15 - feature engineering | Use time-based windows rather than row counts, and treat the multi-hour gaps as breaks. Regime (off, offloaded, loaded) dominates the distributions, so global thresholds such as the IQR fences above are poor anomaly signals. |

## Open points

- Meaning of `Oil_level`, `Pressure_switch` and `Caudal_impulses` given their
  high active shares (finding 16).
- Whether the multi-hour gaps are compressor downtime or logging outages
  (finding 7); the data alone cannot tell.
- The upstream 1-in-10 subsampling (finding 6) is not documented by UCI; the
  1 Hz original is not available in this file.

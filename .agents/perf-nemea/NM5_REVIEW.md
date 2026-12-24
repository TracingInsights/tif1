# Review of NM5 (24 December 2026)

Result: ready. Nothing must be fixed.

## Must fix

None.

## Optional

1. For the integrator, a choice and not a fault: the loop alone wins (129 to 61 ms), but the loop followed by the
   other laps loses 23 to 37 ms, in 0 of 8 pairs for five of the six rows and with a slower wall in all six.
   Example: fastest laps, then `fetch_all_laps_telemetry()`. The report says so openly. My own four probe
   pairs of that script gave the same picture (control 129-200 ms in total, candidate 150-224, slower in 3 of 4).
2. (Fixed at 09:39 IST.) `NM5.md`, changelog text: "about 25-35 ms more" should be "about 23-37 ms more", the measured range.
3. (Fixed at 09:39 IST.) `NM5.md`: the earlier run quoted for one and two drivers (229 to 209, 240 to 220) and the first of the "two runs"
   with 8/8 walls are no longer in a file. `NM5_ab_shapes.json` was overwritten. Say so, or drop them.
4. `src/tif1/models_polars.py:3391-3394`: `single_lap_drivers` and `_lazy_telemetry_waves` change outside
   `_lazy_telemetry_lock`. With 8 threads the frames stayed right (below). The worst case I see is one more
   or one less row read.
5. A payload row that is readable but damaged (for example text in `speed`) now gives nulls for that lap, where
   the intact driver row gave the values. A lap read without `load()` already did this (Pergamon P6), and
   both rows are written from the same payload, so I do not expect it in practice.

## Checked and fine

- Real laps, 2025 Bahrain race and qualifying: 259 lone-lap frames (all fastest laps and a sample of the others)
  equal the frames of the driver rows in class, schema, column order, nulls, values and driver.
- Ten damaged payloads (short, scalar, mixed or missing columns, a list, empty lists): no exception reaches the
  caller. Where no frame can be built, the driver row answers.
- 8 threads over all laps with a very short switch interval: 88 rounds, 0 wrong frames.
- No numpy, pandas or pyarrow import in the loop.
- Order of `fetch_all_laps_telemetry()` after lone laps, `iterlaps()` with one and with many laps per driver, a
  lap without a payload, a cold session: read in the code and covered by tests. The tests that count row reads
  would fail without the rule.
- After three lone drivers the next read takes all rows. The control did that at the third driver, so after a
  plain `load()` no script reads more rows than before. Laps read before `load()` also count as lone drivers,
  because `load()` resets the wave count but not `single_lap_drivers`. Such a script can start the full read
  earlier than the control. That costs time, never values.
- `nemea_nm5_parity.py` can fail and compares two sessions on two routes. It also counts laps without a payload,
  a number that the report does not give.
- The medians in the tables match the JSON files, and the A/A arm supports the loop and memory claims.
- Not run: the test suite, benchmarks, 3.11 to 3.15, Windows, macOS.

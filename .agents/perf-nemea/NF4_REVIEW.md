# Review of NF4 (24 December 2026, 10:30 IST)

**1 must-fix point, text only.** The code is ready: values, dtypes, class, key order and chunks equal the control.

## Must fix

1. `NF4.md`, section 7, changelog text: "Reading the telemetry of a whole race from the cache is up to about 20%
   faster on a 4-core machine". The A/B of that call (`all_tel` step) is 60.9 -> 54.2 ms, 11%, with 11 of 16 pairs, and
   the identical copy moved the same step from 55.9 to 62.0 ms. The 22% are the tier read inside the phase probe
   (68.2 -> 53.1) and the `iterlaps` loop of the notebook workload (81.5 -> 63.3, 13 of 16), whose control was
   70.1 and 67.4 ms in the A/A block. The report lists these weak points itself, the changelog does not. Proposed
   text: "The warm `iterlaps` telemetry workload is about 7% faster in wall time on a 4-core machine (14 of 16
   pairs), reading a whole race at once gains less, peak memory is about 25 MB lower."

## Optional

1. The all-laps read alone does not meet the round's rule (11 of 16; 12 are needed). The report says so. The case
   rests on the notebook workload. The integrator should know that before the numbers are quoted.
2. `cache.py`, `_cut_polars_laps`: `wanted[driver]` can only raise `KeyError` if SQLite returns a driver that was
   not asked for, which the query excludes. The old code had the same line. No change needed.

## Checked and fine

- Sandbox, fresh processes against the control, 2025 Bahrain race (1,128 laps) and qualifying (277): same keys in
  the same order, same schema, same row hashes of every lap frame, one chunk per frame. The same for
  `car_data["VER"]` and a driver's merged telemetry. Neither numpy nor pyarrow is imported.
- Threads after the read, 4 cores: 6 against 10; the four `polars-N` threads are not started. Peak memory 343 against
  367-374 MB, two runs each. Both claims hold.
- Each lap frame is a slice of its own driver's frame. Before, it was a slice of a chunk of the joined frame, so no
  more memory is shared than before, and a kept lap keeps only its driver alive.
- Error paths by reading: a row that cannot be read keeps its error and its warning; wrong lap spans cost only their
  driver; more than one schema keeps the old order of the keys. The tests cover all three, and the `pl.concat` test
  fails on the old code.
- The pyarrow path is unchanged, also its number of workers. Without threads (Pyodide) and with one CPU the serial
  branch runs, which cuts the same way.
- Not checked: Windows, macOS, Python versions other than 3.13.

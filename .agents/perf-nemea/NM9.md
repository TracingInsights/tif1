# NM9: pandas laps selections in a loop

## Hypothesis

`[s.laps.pick_drivers(d).pick_fastest() for d in s.drivers]` takes about 28 ms on every call on pandas.
`pick_teams` for 20 rows takes 14 ms, `get_driver(d)` for all drivers 14 / 6 ms. Part of that is
avoidable: pandas' `take`, `isin` on a category column, and the row read.

## Ceiling

`tools/perf/nemea_nm9_probe.py`, `control_nohuge`, 2025 Bahrain race, 20 drivers, median of 30 loops in ms:

| part | laptop | sandbox | sandbox, candidate |
| --- | --- | --- | --- |
| whole loop, car numbers | 27.5 | 12.3 | 2.8 |
| whole loop, driver codes | 26.0 | 11.2 | 2.1 |
| `pick_drivers` alone, numbers | 18.6 | 7.6 | 1.4 |
| pandas' take of 20 masks | 8.4 | 3.6 | not used for a run of rows |
| the same rows as slices (`iloc[a:b]`) | 1.3 | 0.6 | |
| `pick_fastest` on frames seen before | 3.7 | 1.5 | 0.9 |
| `pick_teams` x20 | 12.4 | 5.0 | 3.7 |
| `get_driver` x20 | 5.8 | 2.3 | unchanged |

- The masks cost about 10 ms on the laptop: `isin` on the category column takes ~100-240 us, and the object
  `DriverNumber` column was hashed twice.
- `pick_fastest` on a new frame cost about 130 us more than on a frame seen before. The memo of the
  interleaved row dtype is keyed by dtype ids. pandas makes a new `BooleanDtype` for each
  `BooleanArray`, so the key never matched on a new selection (2000 misses in 2000 calls).

## What changed

`src/tif1/models.py` only.

1. `Laps._category_mask`: driver and team masks come from the category codes.
2. `Laps._rows`: rows that form one run are a slice, as `pick_driver` does since Elis E7. Used by
   `pick_drivers`, `pick_driver` (numbers), `pick_team`, `pick_teams` (one name).
3. `_driver_number_mask`: one comparison for one number on an object column.
4. `pick_fastest` reads its two columns as stored, without a Series for each.
5. `_row_interleaved_dtype`: `BooleanDtype` is keyed by its class. This helps every `laps.iloc[i]`
   and `pick_fastest` on a new frame.

There is no cached driver-to-rows index. The mask from the codes takes a few microseconds and is read
from the column on each call, so there is nothing to invalidate when the data changes.

## Measurements

Control: `control_nohuge`. Both trees have huge-page buffers off; that line in `cache.py` is not my change.
`mycenae_ab.py` over `nemea_survey.py`, pandas, 8 interleaved pairs, fresh processes, medians in ms.

| step | sandbox control | candidate | won | laptop control | candidate | won |
| --- | --- | --- | --- | --- | --- | --- |
| quali `grid_loop`, 1st | 11.7 | 3.1 | 8 | 32.2 | 6.9 | 8 |
| quali `grid_loop`, 2nd | 10.4 | 2.5 | 8 | 30.2 | 6.3 | 8 |
| quali `fastest_per_segment`, 1st | 0.9 | 0.7 | 8 | 1.9 | 1.3 | 8 |
| quali wall | 286.5 | 260.4 | 6 | 593.6 | 522.2 | 7 |
| driver_loop fastest `car_data`, 1st | 79.7 | 67.5 | 8 | 256.9 | 228.3 | 5 |
| driver_loop fastest `car_data`, 2nd | 17.5 | 6.3 | 8 | 39.0 | 16.2 | 8 |
| driver_loop fastest `get_telemetry`, 1st | 11.8 | 2.9 | 8 | 29.4 | 7.9 | 8 |
| driver_loop fastest `get_telemetry`, 2nd | 11.6 | 2.7 | 8 | 29.6 | 7.2 | 8 |
| driver_loop wall | 382.0 | 334.6 | 8 | 872.3 | 823.0 | 7 |
| results_loop `pick_teams` x20, 1st | 6.4 | 4.9 | 8 | 14.4 | 11.1 | 7 |
| results_loop `pick_teams` x20, 2nd | 5.0 | 3.8 | 8 | 13.2 | 9.2 | 6 |
| results_loop `get_driver` x20, 1st | 7.8 | 7.6 | 4 | 14.8 | 15.1 | 2 |
| results_loop wall | 274.6 | 266.0 | 6 | 583.4 | 583.3 | 5 |

A/A on the sandbox (the control against itself): the quali wall moved +3% and the driver_loop wall +8%
(2 of 8 pairs each). `grid_loop` moved from 12.4 to 13.0. So the walls are noisy to about 8%, and the claim
is the phase win. The walls are not worse.

The first `quicklaps` in the quali flow goes from 0.6 to 0.8 ms on the sandbox (0 of 8). Its code did not
change. My explanation, not measured: the grid loop no longer does the process's first boolean takes, so
the next step pays for them.

Not changed:
- `get_driver`: 2.3 ms for 20 drivers on the sandbox, 5.8 on the laptop, spread over many small steps. The
  higher first call includes the first build of `results`. Less than 5 ms to win.
- `pick_teams` with a list, and teams whose rows are not one run, still pay pandas' take (most of what is left).

Checks:
- Parity: 0 of 133 pandas surfaces differ (sandbox, final tree).
- `tools/perf/nemea_nm9_compare.py` runs the control's `models.py` beside mine on six real sessions
  (2025 race, qualifying, FP2, sprint; Monaco 1998; Monza 2010) and about 30 forms of the table each (empty,
  filtered, sorted, stacked, other dtypes, holes, missing or duplicated columns). 48,282 results are the
  same: values, dtypes, index class, labels, session and exceptions. It found one fault in my first version
  (a duplicated `Driver` column), which is fixed and has a test.
- Tests on the sandbox: `test_nemea_nm9.py`, `test_elis_e7.py`, `test_pergamon_q7_rows.py`,
  `test_private_seams.py` and every unit file with lap, model, parity or driver in its name: 758 passed,
  5 skipped, 1 failed. The failure is `test_the_canary_installs_every_seam_package`: it needs a file that
  the sandbox does not receive. The same file passed on the laptop.
- ruff and ty pass on the changed files and `src/tif1`.

## Verdict

SHIP. The loop over every driver's fastest lap is about 4 times faster on both machines.

## Changelog text

- pandas: `laps.pick_drivers(d).pick_fastest()` in a loop over all drivers is about 3 times faster.
  `pick_drivers`, `pick_driver`, `pick_team` and `pick_teams` with one name read category codes; laps that
  are one run of rows come back as a slice. `pick_fastest` no longer works out the row dtype again for every new selection.

## Notes for the integrator

- Files: `src/tif1/models.py`, `tests/unit/test_nemea_nm9.py`, `tools/perf/nemea_nm9_probe.py`,
  `tools/perf/nemea_nm9_compare.py`. Do not take the `_HUGE_PAGE_ROWS` line in `cache.py`.
- `_row_interleaved_dtype` is outside the `pick_*` methods, but `pick_fastest` depends on it.
- NM3 and NM4 flows also go through `pick_drivers` and `pick_fastest`: the gains overlap, do not add them.
- At 10:01 IST, NM3 (about lines 1330-1352 and 2048) and NM12 (about line 3568) also edit `models.py`.
  Their hunks do not overlap mine. NM4 had no change there.
- A selection that is one run now shares memory with the session table (copy-on-write), as `pick_driver`
  already did. Writes do not cross (tested), but a kept selection keeps the table's blocks alive.
- No new private pandas API. `_get_column_array`, already used by `_column_array`, has no entry in the seam
  table; its fallback is `_ixs`.
- Review points: the final numbers were moved to the sandbox and the waiting laptop jobs were stopped. The
  laptop columns above were finished before that.
- Not run: the whole unit suite, the property suite, the perf gate, polars parity (no polars code changed).

## Integrator's change after the review (24 December 2026)

A run is now copied (`Laps._run_rows`), because copy-on-write does not protect the masked and category arrays
of a slice: a write to `picked["WindDirection"].to_numpy()` reached `session.laps`. `pick_driver` had this fault
since Elis E7 and is fixed too. The notes above about shared memory are out of date.
`tools/perf/nemea_nm9_copy.py`, sandbox, median of 40 loops over 20 drivers in one process: boolean take 4.3-4.5 ms,
slice 0.7, slice and copy 1.6-1.7. The loop `pick_drivers(d).pick_fastest()` takes 12.4 ms on the control and 3.7
with the copy. Say "about 3 times faster", not 4.

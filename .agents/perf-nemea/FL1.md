# FL1: the warm pandas `car_data` loop against its floor

Script: `s = tif1.get_session(2025, 4, "R", lib="pandas"); [s.car_data[d] for d in s.drivers]`.
24 December 2026. Control: `tools/perf/zz_base_src`, the combined change of the round. All numbers are from the sandbox
(4 cores, 8 GB, healthy memory), fresh processes, interleaved, medians in ms. Tool: `tools/perf/nemea_fl1_split.py`.
The timer starts after `get_session`.

## The split, before any change

The loop runs on one thread. It does not wait for another one: the same loop pinned to one core takes the same time.
Self time of each part, 20 drivers, 7 runs on four cores and 5 runs on one core. "Faults" are minor page faults.

| Part | four cores | one core | system time | faults |
| --- | --- | --- | --- | --- |
| SQLite read | 23.2 | 23.3 | 11.9 | 13,308 |
| lz4 decompression | 32.7 | 33.5 | 15.7 | 23,222 |
| widening | 8.3 | 7.8 | 7.9 | 6,878 |
| decode: arrays and object columns | 6.1 | 6.2 | 0 | 356 |
| decode: string column | 6.4 | 6.2 | 0 | 8 |
| merge: close the gaps of the repeated samples | 24.9 | 24.9 | 0 | 10 |
| merge: string column, which rows | 2.9 | 2.9 | 0 | 25 |
| merge: two row layouts (2 drivers) | 5.3 | 5.0 | 3.9 | 3,330 |
| lap list of the driver | 23.2 | 23.0 | 0.1 | 108 |
| lap join (clock order, repeats, `Time`) | 16.6 | 16.4 | 0 | 22 |
| `pick_driver`, dictionary lookup | 8.5 | 8.6 | 0 | 40 |
| `Time` = `SessionTime` | 2.3 | 2.4 | 0 | 7 |
| DataFrame objects | 1.2 | 1.2 | 0 | 1 |
| one-time pandas check | 1.8 | 1.7 | 0 | 10 |
| waiting for threads | 0 | 0 | | |
| garbage collection (3 runs) | 0.5 | 0.5 | 0 | 0 |
| rest of the loop, clock check | 3.1 | 3.2 | 0.6 | 134 |
| measured, with timers | 166.5 | 167.3 | | |

About 60 ms were pandas and Python work around the row: the lap list, the lap join and the merge.

## The floor

`get_session` in the same process, then read and decompress the 20 rows and keep the buffers. The floor does not widen
the clocks or build a frame, so it has 80 MB less to touch.

| Arm | phase | wall |
| --- | --- | --- |
| control | 171.5 | 410.5 |
| floor, `SELECT frame`, one thread | 63.4 | 302.2 |
| floor, `blobopen`, one thread | 41.5 | 278.3 |
| floor, `blobopen` on four connections | 21.4 | 264.7 |
| control, one core | 171.3 | 398.9 |
| floor, `blobopen`, one core | 42.0 | 282.5 |

`get_session` itself is outside the timer; in the wall it is the same in every arm. Of the 108 ms between the control and
the `SELECT` floor, about 8 are widening, and about 100 are pandas, numpy and Python work.

## What I planned, largest expected saving first

1. Read the row with one copy (`blobopen` on the main connection). The floor said 22 ms.
2. Build text, object and constant columns after the choice of the rows, once and at their final size.
3. Read the lap list from the stored columns.
4. Join a frame that is in clock order already without the general join.

Dropped before building: reading ahead (NM2), decoding in the workers (D4, NF3), huge pages (NM1), native code (NF7),
another stored format. A read of the driver's own row in a worker while the calling thread builds the lap list has nothing
left to overlap once the lap list costs 0.1 ms a driver.

## What changed

- `core_utils/frame_codec.py`: `decode_driver_merged` decodes with `codes_only=True`. `DriverAhead`, `Driver` and the other
  text columns stay dictionary codes until `merged` knows which samples it keeps. Before, they were built for every
  stored sample, then moved or cut into about 57 pieces. Rows that a session holds (NM3) and lap frames decode as before.
- `models.py`, `Laps._telemetry_refs`: the driver codes and lap numbers are read as stored. Before: two column selections,
  `dropna`, and one value at a time. Other column types take the old way.
- `models.py`, `Laps.telemetry`: the "one driver only" check counts category codes.
- `tests/unit/test_nemea_fl1.py`. Tools: `nemea_fl1_split.py`, `nemea_fl1_parity.py`, `nemea_fl1_gather.py`, and a paragraph
  in `tools/perf/README.md`.

`cache.py`, `core.py`, the stored format and polars are not changed.

## Measurements

One by one, 8 interleaved pairs, each arm on top of the one above. Pairs won against the control in brackets.

| Arm | phase | wall |
| --- | --- | --- |
| control | 159.6 | 386.5 |
| the control again (A/A) | 159.0 (4) | 384.1 (4) |
| + 1, one-copy read | 154.4 (4) | 398.9 (4) |
| + 2, columns built once | 136.5 (8) | 365.5 (5) |
| + 3 and 4, lap list and join | 115.1 (8) | 342.9 (7) |

Each step against the arm above it: 1 won 5 of 8 on the phase and 3 on the wall; 2 won 8 and 8; 3 and 4 won 8 and 7. Change 2 was measured on top of
change 1, which is not in the final tree.

Change 1 failed the rule, so I measured it once more by leaving it out of the full set, 14 rounds:

| Arm | `car_data`, all: phase | wall | `car_data["VER"]`: phase | wall |
| --- | --- | --- | --- | --- |
| 2, 3 and 4 without 1 | 135.5 | 441.5 | 14.5 | 268.7 |
| with 1 | 134.6 (8 of 14) | 431.1 (6) | 13.3 (9) | 271.7 (6) |
| with 1, a second copy | 130.5 (10 of 14) | 440.7 (9) | 12.9 (12) | 266.1 (7) |

**Change 1 is out.** In the floor it halves the page faults, because the loop there keeps nothing but the row buffers and the C library
reuses the memory of the last row. In the real loop the number of faults falls by 2% only. My explanation, not
tested: the columns that stay alive take the freed memory. The patch is kept as `FL1_blob_rejected.patch`.

Change 4 measured alone, by leaving it out, 10 rounds:

| Arm | `car_data`, all: phase | wall | one driver's `.telemetry` three times: phase | wall |
| --- | --- | --- | --- | --- |
| 2 and 3 | 122.7 | 352.0 | 25.6 | 252.4 |
| 2, 3 and 4 | 122.5 (5 of 10) | 348.0 (5) | 24.3 (7 of 10) | 256.2 (4) |

**Change 4 is out** too: 40 lines for nothing that shows. It had passed all checks. The patch is kept as `FL1_join_rejected.patch` (`models.py` with 3 and 4).

### Beside the floors, 10 interleaved rounds

**This run and the next one had change 4 in the tree.** The final tree has 2 and 3 only. It was timed against the tree with change 4 (table above:
122.7 against 122.5 ms), not directly against the control. That last run was queued, but the sandbox went into its cool-down at 12:13 IST.

| Arm | phase | wall | peak MB |
| --- | --- | --- | --- |
| control | 166.4 | 408.0 | 348 |
| **FL1 (with change 4)** | **127.2 (10 of 10)** | **363.0 (10 of 10)** | 343 |
| floor, `SELECT frame`, one thread | 64.4 | 307.1 | 271 |
| floor, `blobopen`, one thread | 41.8 | 273.2 | 268 |
| floor, `blobopen` on four connections | 18.7 | 253.6 | 282 |

39 ms less in the loop (24%) and 45 ms less on the wall (11%).

### The other scripts, 8 interleaved pairs

The sandbox was about 15% slower in this run than in the one above. The pairs are interleaved, so the comparison holds.

| Script | phase: control / A/A / FL1 | wall: control / A/A / FL1 | peak MB: control / FL1 |
| --- | --- | --- | --- |
| `car_data`, every driver | 189.5 / 182.7 (5) / 139.8 (8) | 459.7 / 483.7 (3) / 423.4 (8) | 348 / 343 |
| `car_data`, three drivers | 41.5 / 43.3 (2) / 34.1 (8) | 290.6 / 317.8 (1) / 287.7 (5) | 155 / 150 |
| `car_data["VER"]` | 22.4 / 21.2 (5) / 14.6 (8) | 286.9 / 290.7 (3) / 284.9 (4) | 131 / 126 |
| fastest lap of every driver | 37.5 / 38.9 (2) / 36.5 (4) | 304.7 / 288.1 (6) / 290.6 (3) | 128 / 128 |
| `fetch_all_laps_telemetry()` | 74.1 / 63.8 (8) / 67.4 (5) | 341.8 / 357.8 (4) / 343.4 (3) | 358 / 358 |
| one driver's `.telemetry`, three times | 38.4 / 35.9 (4) / 27.8 (7) | 318.6 / 286.1 (7) / 275.5 (6) | 150 / 144 |

- `car_data` of one driver: 7 ms less. The wall is inside the noise.
- The fastest-lap loop and `fetch_all` run none of the changed code. Their differences are inside the A/A.
- Nothing got slower and no script needs more memory.

### The split after the change

With timers, 5 runs, in that slower run, change 4 included (sum 131 ms, before 166): lz4 34, SQLite 25, gaps 15, lap join 12, widening 9, string
column 7, two layouts 5, `pick_driver` 5, `Time` = `SessionTime` 3, lap list 2, arrays 2, one-time check 2, dictionary 2, the rest 8.

## What is left and why

Above the `SELECT` floor the loop had 102 ms, now it has 63. Above the `blobopen` floor it had 125, now 85.

- Closing the gaps, 15 ms: every kept sample moves down by one place per lap boundary, 17 columns. `nemea_fl1_gather.py`: the whole block at
  once 0.54 ms a row, column by column 0.58, `memoryview` 0.44, through a buffer 0.70. The best one saves 2 ms in all: not built.
- Lap join, 12 ms, and `Time` = `SessionTime`, 3 ms: `Laps.telemetry` sets a lap clock that `car_data` replaces at once. To skip
  it, `LazyTelemetryDict` in `models_shared.py` has to tell `Laps.telemetry` so. That file was not mine. My estimate is about 5 ms.
  Writing `Time` into its block in place would save as much, but it changes the block layout, and then `add_distance()` and others make a
  shallow copy where they make a deep one today. An edit through `to_numpy()` could then cross between two frames. Not built.
- Widening, string column and `pick_driver`, 21 ms: new memory and one pass each.

## Checks

All on the sandbox, on the final `src`:

- Parity: 0 of 133 pandas and 0 of 131 polars surfaces differ.
- `nemea_fl1_parity.py`, control against this tree: 0 of 504. `car_data` of every driver, race and qualifying, after nine edits of `session.laps`:
  none, `Driver` as text, `LapNumber` as floats with a hole, missing values, shuffled, filtered, repeated rows, a lap that is not stored, another lap start. Then
  every array of the returned frames is overwritten in place and a new session reads again. The digest covers values, dtypes, column order,
  index, class, attributes and block layout.
- `nemea_nm3_parity.py --every 4`: 0 of 1,208 (lap selections, out of order, one lap, no lap start, edits in between).
  `nemea_nm2_compare.py`: 0 of 272.
- `test_nemea_fl1.py` passes. It compares the new decode with the full decode on one and two row layouts and eight lap selections, and the
  new lap list with the old selection on seven kinds of columns. It also covers a damaged, missing or uncommitted row, a closed cache, four threads, a forked child, and edits
  through `to_numpy()`, `values` and the array.
- 692 tests pass, none fail, with all repository files sent: every `test_nemea_*.py`, the seam table, the perf gate comparison, the codec, frame, row read, build path and parity
  test files. Before change 4 was taken out, the 100 or so unit files that name telemetry or laps gave 4,130 passed, 2 failed and 15 errors. The tests that failed
  need files the sandbox had not received (`payloads.bin.xz`, the canary workflow). They are among the 692.
- `ruff check`, `ruff format --check` and `ty check src/tif1`: clean.

## Verdict

**SHIP.** `car_data` of every driver goes from 166 to 127 ms (10 of 10) and the wall from 408 to 363 ms (10 of 10),
measured with change 4, which adds nothing. It is not at the floor: see "What is left".

## Changelog text

> Pandas: `session.car_data[driver]` and `laps.pick_drivers(driver).telemetry` on a cached session are faster. A loop over all
> drivers of the 2025 Bahrain race takes 127 instead of 166 ms, one driver about a third less (4 cores). The text columns are built once, for the
> samples that are kept, and the lap list reads the stored columns.

## Notes for the integrator

- Merge `FL1.src.patch` (`frame_codec.py`, `models.py`), the test file, the three `nemea_fl1_*.py` tools and the README paragraph.
  Do not take the two `FL1_*_rejected.patch` files.
- One difference that no value shows: the `DriverAhead` column of these frames now has one Arrow chunk. It had one per lap.
- The first `.telemetry` of a driver uses the new decode. The second and later ones (NM3, held rows) use the old one and gain only from the lap list.
- `models.py` now reads `_data` and `_mask` of a masked integer array. `frame_codec.py` does so already.
  `test_private_seams.py` has no entry for them, and I added none.
- The parity tool prints a warning for lap 58: one of its edits asks for a lap that no session has.
- For a follow-up: `models_shared.py` could tell `Laps.telemetry` that `Time` is replaced (about 5 ms, an estimate).
- Still open: one A/B of the final tree against the control, after 14:21 IST:
  `python3 tools/perf/box_run.py --id FL1 -- '$PY tools/perf/nemea_fl1_split.py --arms control=tools/perf/zz_base_src,candidate=src --work all,ver,tel3 --pairs 8'`.
  The folder `/data/home/nemea/FL1` on the sandbox can be deleted after that.
- Not run: the whole unit suite, the property suite, the perf gate, other Python or pandas versions, fragmented memory. The perf gate has no
  phase for `session.car_data`, so its baseline should not move and it would not catch a loss here.

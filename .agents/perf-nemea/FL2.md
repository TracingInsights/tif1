# FL2. The warm polars loop `[s.car_data[d] for d in s.drivers]`

24 December 2026. All numbers are from the sandbox (4 cores, 8 GB), fresh offline processes, warm cache,
2025 Bahrain race (20 rows, 83 MB stored, 863,004 joined samples), medians in ms. Control:
`tools/perf/zz_base_src`.

## 1. The split and the floor, before any change

`tools/perf/nemea_fl2_split.py`, 6 rounds on four cores, 5 rounds on one. Self times: a step excludes the steps
inside it.

| part | 4 cores | 1 core |
| :--- | ---: | ---: |
| `s.drivers`, `s.laps` | 4.9 | 4.6 |
| SQLite: query, copy of the row, release of the row | 49.1 | 43.6 |
| second copy of the row (`blob[8:]`) | 4.2 | 4.0 |
| decompression and decode in polars' reader | 77.6 | 75.1 |
| cut into 1,128 lap frames | 4.5 | 4.7 |
| bind and memoize the lap frames, references | 5.8 | 5.6 |
| lap join: stack the frames | 5.1 | 5.0 |
| lap join: compare laps and clocks | 7.0 | 7.0 |
| lap join: filter, a copy of every column | 9.0 | 9.0 |
| lap join: `Time` from the lap start (then replaced by `SessionTime`) | 3.9 | 3.8 |
| other DataFrame objects | 4.9 | 4.8 |
| waiting for threads | 2.9 | 1.4 |
| garbage collection (inside the others) | 0.4 | 0.4 |
| **loop** | **172.7** | **162.5** |
| page faults, thousands | 84 | 84 |

- Of the 77.6 ms in the reader, about 45 are left when the same rows are stored without compression. So LZ4 is
  about 33 ms and the copy into fresh memory about 45.
- The loop uses one core. Without `load()` nothing read several rows together: the rule "the third driver
  reads every row left" (Naxos N2) needs the laps that `load()` registers. NM2 wrote that polars already
  does this. That is true after `load()` only.

Floor after `get_session`, the same 20 rows and nothing else: **105 ms on one thread** (24 SQLite, 80 reader),
**46 ms on four threads** (minimum 32). On one core both take 94 to 100.

So 173 ms were 127 above the four-thread floor: about 60 for one core instead of four, about 28 for copies
of the row that the floor does not make, about 40 for the lap frames and the join.

## 2. Changes, in order of the expected saving

| | change | result |
| --- | --- | --- |
| 1 | A loop over the drivers reads the next rows in worker threads | kept |
| 2 | Join from the driver's whole stored row, without lap frames and without a copy | kept |
| 3 | Read a single row on a reader connection, in two parts: no second copy of 4 MB | kept |
| 4 | Suspend garbage collection | dropped before building: 0.4 ms |

1 to 3 share one new read (`Cache.get_polars_rows`), so they were built and timed together, not one by one as
the brief asks. The profile after the change shows the parts: section 3.

What `DO_NOT_RETRY.md` says about this: E5 (reads ahead of a loop over every *lap*) and D4/D9 are about
pandas rows. NM2 rejected the same idea for pandas: 17 ms, only 6 of 11 sessions, 9 ms slower for 7 drivers.
Here the session decides, not the cache, so it knows the order of `session.drivers`. In both timed sessions this order is
that of the laps table; a unit test covers a table in another order. The read of
several rows is one blocking call: no thread is left running, nothing to cancel at exit or in a fork.

### How it works

- A row that is held is not read again for a lap it lacks (a lap in the laps table without telemetry). An
  earlier version of this change did read it twice in that case (found by reading, then fixed). The 2025 Bahrain race has
  no such lap, so no timing shows it. A test counts the reads.
- `Session._polars_driver_row(driver, refs)` gives the stored row when the laps asked for are exactly the laps of
  the row, `load()` left nothing pending, and no lap of the driver was handed out as a frame. Otherwise the
  old path answers, unchanged.
- `Session._polars_rows_to_read`: requests 1 to 3 read one row each. When requests 1 to 4 followed `session.drivers` or the
  laps table from the first driver on, request 4 reads four rows, request 8 every row left. Another
  order reads row by row. The orders are compared only when they are already in memory: no fetch.
- The rows stay in the session memo as `PolarsRowSource`. A lap frame is cut when somebody reads it.
- `_join_stored_laps`: the join drops only first rows of a lap, so its answer is the stored blocks, some of
  them one row shorter. They share the memory of the row. The chunks have the same lengths as before
  (57 for 57 laps), so `to_numpy()` of a column still gives a writable copy.
- `car_data[d]` puts `SessionTime` in `Time` directly. Before, `Time` was computed and replaced.

### Variants of the read ahead

| variant | whole loop | loop that stops early |
| --- | --- | --- |
| four rows at request 3, the rest at 7 | 173.5 -> 81.0 (8/8) | 3 drivers: 34.2 -> 38.2 (3/8), +43 MB: a loss |
| **four rows at request 4, the rest at 8 (kept)** | 161.5 -> 64.1 (8/8) | 3: 30.4 -> 24.2 (8/8); 4: 38.1 -> 34.7 (7/8); 10: 91.2 -> 63.7 (8/8), +138 MB |
| 4 rows at request 4, 8 at 8, the rest at 16 | 173.9 -> 87.7 (8/8) | 10: 92.6 -> 61.3 (8/8), +76 MB |

The last two against each other, 8 pairs: whole loop 77.6 against 85.9 (the kept one won 7), wall 205 against 218
(7); ten drivers 78.6 against 71.7 (the kept one won 2). I kept the faster whole loop, the goal of this job. The
price is memory for a loop that stops at 8 to 15 drivers.

## 3. Measurements of the kept version

Interleaved, 8 pairs, `mycenae_ab.py` with `tools/perf/nemea_fl2_flows.py`. Two runs of the kept rule:
A = `FL2_flows.json` (11:39 IST, quiet box), B = `FL2_final.json` (11:54, the box was slower for both arms). Won pairs in brackets.

| flow | step | A | B |
| :--- | :--- | :--- | :--- |
| **the script, 20 drivers** | call | 161.5 -> 64.1 (8) | 190.5 -> 91.7 (8) |
| | wall | 272.7 -> 177.2 (8), -35% | 321.4 -> 225.6 (8), -30% |
| | peak MB | 319.6 -> 337.6 (0) | 320.0 -> 337.4 (0) |
| the script, then a distance and a filter on every frame | call | - | 178.2 -> 75.7 (8) |
| | the use of the frames | - | 69.9 -> 71.4 (4) |
| the script, qualifying | call | 69.0 -> 41.9 (8) | - |
| | wall | 176.2 -> 148.5 (8) | - |
| the script, drivers in reverse order | call | 155.2 -> 113.5 (8) | - |
| the script after `load()` (old path) | call | 72.2 -> 71.9 (3) | - |
| first 3 drivers | call | 30.4 -> 24.2 (8) | - |
| first 4 drivers | call | 38.1 -> 34.7 (7) | 45.5 -> 49.1 (0) |
| | peak MB | 121.8 -> 169.2 (0) | 122.2 -> 165.5 (0) |
| first 5 drivers | call | 49.3 -> 36.3 (8) | - |
| first 10 drivers | call | 91.2 -> 63.7 (8) | 102.6 -> 91.7 (8) |
| | peak MB | 197.0 -> 335.0 (0) | 197.4 -> 335.9 (0) |

What must not lose:

| flow | call | wall | peak MB |
| :--- | :--- | :--- | :--- |
| `s.car_data["VER"]` alone (B) | 16.2 -> 12.7 (8) | 134.4 -> 129.2 (6) | 82.0 -> 77.5 (8) |
| VER and HAM (A) | 20.7 -> 16.8 (8) | 118.1 -> 117.7 (5) | 97.3 -> 91.5 (8) |
| fastest lap of every driver (A) | 30.4 -> 29.3 (6) | 131.8 -> 129.2 (6) | 83.0 -> 83.1 (3) |
| `fetch_all_laps_telemetry()` (A) | 40.8 -> 40.2 (6) | 157.7 -> 154.6 (7) | 329.3 -> 329.3 (4) |
| `.telemetry` of one driver, first of three (A) | 13.3 -> 11.3 (8) | 120.2 -> 120.7 (5) | 81.3 -> 76.9 (8) |
| the same, second (A) | 1.4 -> 1.1 (8) | | |

The fastest-lap and the all-laps flows run almost the same code; their differences are noise.

Run C = `FL2_last.json` (12:06 IST), the final sources, after the fix of the double read:

| flow | call | wall | peak MB |
| :--- | :--- | :--- | :--- |
| **the script, 20 drivers** | 180.7 -> 82.1 (8) | 311.0 -> 207.5 (8), -33% | 320.1 -> 337.8 (0) |
| the script, then `fetch_all_laps_telemetry()` | 176.0 -> 77.0 (8), then 0.3 -> 8.4 (0) | 297.2 -> 212.1 (8) | 320.0 -> 346.3 (0) |
| `s.car_data["VER"]` alone | 15.3 -> 12.3 (8) | 123.2 -> 123.9 (5) | 82.1 -> 77.5 (8) |
| first 4 drivers | 43.6 -> 44.5 (4) | 155.2 -> 158.7 (2) | 122.4 -> 167.2 (0) |
| `fetch_all_laps_telemetry()` | 48.7 -> 45.0 (5) | 171.5 -> 170.5 (5) | 330.0 -> 329.6 (6) |
| `.telemetry` of one driver, first and second | 14.2 -> 11.1 (7), 1.4 -> 1.1 (8) | 125.3 -> 122.7 (6) | 81.6 -> 77.2 (8) |

A moved cost: the loop no longer cuts lap frames, so a script that reads every lap frame afterwards pays 8 ms there,
of the 99 saved before.

### The split after the change (`FL2_split.txt`, same job as B)

| part | 4 cores | 1 core |
| :--- | ---: | ---: |
| `s.drivers`, `s.laps` | 4.7 | 4.5 |
| reads: rows 1 to 3 alone, 4 to 20 in threads, main thread waits | about 47 | about 95 |
| join of the stored rows | 10.5 | 10.2 |
| the rest | about 6 | about 6 |
| **loop** (without timers) | **63.7** | **112.4** |
| floor of the 20 rows in the same job | **33.2** | - |
| page faults, thousands | 54 | 54 |

The gap to the four-thread floor was 127 ms and is now about 30: about 14 for three rows read alone, 10 for the join (1,128 slices), 6
for the laps. The timers of worker threads are mixed into the read row, so its two parts are not given apart.
On one core the change still saves about 50 ms: that is the copies, not the threads.

## 4. Checks

On the final sources, sandbox, 12:10 IST:

- `delphi_parity.py`: 0 of 131 polars and 0 of 133 pandas surfaces differ.
- `nemea_fl2_compare.py`, control against this tree: 28 of 28 lines equal (`FL2_cmp.txt`). Race and qualifying; 14 orders and
  states: forward, reversed, laps order, one driver, `.telemetry` first, lone laps first, lap frames afterwards, laps dropped,
  reversed, repeated, lap starts moved, frames edited in place, after `load()`, six threads. Compared: class, driver,
  session, schema, chunk lengths, null counts, hashes of every value, whether `to_numpy()` can be written to, and that
  numpy, pandas and pyarrow are imported only where the control imports them.
- 1,278 tests pass: every `test_nemea_*` and `test_mycenae_m1*`, the lazy telemetry, polars and session files. The
  new file covers a damaged, a wrong and a missing row, uncommitted rows, a forked child (simulated by another process id,
  not a real fork), edited laps, edits of returned frames, threads.
- The test of the double read fails on the version before the fix (2 reads instead of 1) and passes now.
- `ruff check`, `ruff format`, `ty check src/tif1` pass.
- Run on an earlier version only (11:48 IST), all passed: `test_frame_adoption`, `test_pergamon_contracts`,
  `test_thebes_contracts`, `test_elis_e6_numpy_free_polars`, `test_models_module`; `test_private_seams` too, but for the one test that
  needs `.github/`.
- Not run: the whole unit suite, the property suite, the perf gate, Windows, macOS, other Python versions, a
  machine with 2 or 3 cores or with more than 4.

## 5. Verdict: SHIP, with one open point for the integrator

The script itself: 8 of 8 pairs in every run. The step takes 50 to 60% less, the process 30 to 35% less.
One driver alone wins the step (about 3 ms, 8 of 8 in every run); its wall is not a claim (4 to 6 of 8).

**"Peak memory must not lose" is not met.** The whole script needs 17 MB more (5%, 0 of 8). A loop that stops early
holds rows it did not use: 45 MB more at four drivers, 138 MB at ten. The measured alternative is windows
of 4, 8 and 16 rows: 76 MB instead of 138 at ten drivers, about 8 to 10 ms more for the whole loop.

**A loop that stops at exactly four drivers gains nothing and can lose:** the step won 7, 0 and 4 of 8 (between 3 ms
less and 4 ms more), the wall 2 of 8 in the last two runs.

## 6. Changelog text

> On polars, `[session.car_data[d] for d in session.drivers]` on a cached session, without `load()`, takes 50 to
> 60% less time for a race on a 4-core machine (the script's process 30 to 35% less). From the fourth driver on, a loop that
> follows `session.drivers` or the laps table reads the next drivers in worker threads, and the joined laps
> share the memory of the stored rows instead of copying it. The whole loop needs about 5% more peak memory, a loop
> that stops at about ten drivers up to 70% more.

## 7. Notes for the integrator

- `FL2.src.patch` applies to `tools/perf/zz_base_src` (`patch -p1` in the folder that holds `src/`). Four files: `cache.py`,
  `core.py`, `models_polars.py`, `models_shared.py`. New test file: `tests/unit/test_nemea_fl2.py`. Tools:
  `nemea_fl2_split.py`, `nemea_fl2_flows.py`, `nemea_fl2_compare.py`; they need a line in `tools/perf/README.md`.
- No change of the stored format, no new dependency, no new private API of another library.
- Not covered, the old path answers: a session after `load()` (it has its own batch rule), a process that
  has imported pyarrow (its reader gives other frames), a forked child, Pyodide.
- `Cache.get_telemetry_frames_batch` has a new option, `held_rows`. It is passed only when a row is held.
- One small change on the old path: `_memoized_telemetry` no longer cuts every held row on polars. Only polars
  rows held by this change reach that line; the laps asked for are cut by `SessionMemo.get`.
- Rows read ahead stay in the session. If a script empties the cache in the middle of the loop, the next drivers
  come from the session, as they do after `load()` since Naxos N2.
- Several threads on one session: the state is plain dicts and lists without a lock. The worst case is a
  row read twice.
- `AGENTS.md`, lazy telemetry paragraph, after the sentence on `load()` of a cached polars session: "Without `load()`,
  `car_data[d]` and a driver's `laps.telemetry` are joined from the driver's whole stored row
  (`Session._polars_driver_row`, `models_polars._join_stored_laps`: slices of the row, same chunk lengths as the
  filter gave), which the memo holds as a `PolarsRowSource`; a loop that follows `session.drivers` or the laps
  table reads three rows alone, then four, then the rest in threads (`_polars_rows_to_read`, Nemea FL2). Once a lap
  frame of the driver was handed out, the lap-by-lap path answers: the script may have edited it."
- What is left above the floor, and why I stopped: reading the first three rows ahead would save up to 14 ms of
  the whole loop and cost a script that reads one to three drivers. The 1,128 slices (10 ms) keep the chunk lengths of
  the old answer; one chunk would be faster, but then `to_numpy()` gives a read-only array.

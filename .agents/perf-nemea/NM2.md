# NM2. Loops over drivers read one row at a time

Measured on 24 December 2026 on the sandbox (4 cores, 8 GB, free huge pages) unless a line says
"laptop". The base arm is `control_nohuge`, which reads rows as NM1 does.

## Hypothesis

`[s.car_data[d] for d in s.drivers]` reads, decompresses and decodes one driver row after
another on the calling thread. The pool can read and decompress the next rows together.

## What changed

- `cache.py`: `Cache.get_driver_merged_frame` first asks the new `Cache._walked_driver_row`. It
  notices a loop that follows the laps' order. The first 6 drivers are read alone, as before. From
  the seventh on, the method reads windows of one row per reader connection (4) in the existing pool.
- The order comes from `load()` (`lazy_telemetry_frame_sources` gets the drivers in the laps'
  order). Without it, the order of the rows in the table is used, which is the order they were
  written in. That is the laps' order only when one eager load wrote them.
- Only the read and the decompression run in the pool. The decode stays on the calling thread.
- A row read ahead is handed out once, so `decode_driver_merged` can still move it in place. It is
  used only if the tier still has the same row (rowid and length).
- Any other order drops the waiting rows and reads one row at a time, as before. Reading one
  driver twice in a row does not break the walk.
- Tests: `tests/unit/test_nemea_nm2.py`. Tools: `tools/perf/nemea_nm2_loops.py` (timing),
  `tools/perf/nemea_nm2_compare.py` (values), `tools/perf/nemea_nm2_orders.py` (order of the loops).
- **Polars: no change.** `Session._ensure_lazy_telemetry` already reads every remaining row in one
  pooled batch at the third driver (Naxos N2, Mycenae M11).

## Measurements

### Variants, first call, ms

| variant | 20 drivers | 2 | 3 | 5 | wall, 20 drivers | rounds |
|---|---|---|---|---|---|---|
| base | 157 | 22.4 | 29.1 | - | 404 | 8 |
| windows of 4 from the second driver | 127 (8 of 8) | 25.3 (0) | 32.0 (2) | - | 376 (7) | 8 |
| windows of 4 from the third driver | 133 (8 of 8) | 21.4 (5) | 33.5 (0) | - | 378 (6) | 8 |
| base | 169 | 24.0 | 32.1 | 51.3 | 442 | 10 |
| the base again (A/A) | 167 (7 of 10) | 26.0 (2) | 32.3 (4) | 52.5 (5) | 418 (9) | 10 |
| a window of 2 at the third driver, then 4 | 156 (9 of 10) | 23.2 (6) | 35.4 (1) | 61.2 (0) | 428 (6) | 10 |

- Pairs won are in brackets. The A/A arm wins 9 of 10 pairs on the wall, so the wall says nothing
  below about 6%.
- Laptop, three drivers, windows of 4 from the third driver: 59 -> 77 ms (1 of 8), 152 -> 195 MB.
- A script that stops on the first row of a window pays for rows it does not use. That is why the
  first two variants lose with 2 or 3 drivers and the third one with 5.

### The variant in the tree: windows of 4 from the seventh driver

`car_data[d]` in the laps' order, medians, ms. Pairs won against the base are in brackets.

| drivers read | rounds | base | the base again (A/A) | NM2 | wall: base / A/A / NM2 | peak MB: base / NM2 |
|---|---|---|---|---|---|---|
| 20 | 16 | 151.5 | 154.3 (7) | 134.4 (14) | 387 / 385 / 372 (NM2 won 12) | 380 / 393 |
| 10 | 8 | 83.1 | 81.9 (5) | 75.4 (7) | 320 / 308 / 304 (6) | 263 / 276 |
| 7 | 8 | 62.2 | 64.0 (4) | 71.4 (0) | 304 / 307 / 311 (3) | 231 / 276 |
| 2 | 8 | 22.8 | 22.4 (3) | 23.3 (3) | 259 / 253 / 252 (3) | 171 / 171 |

- 20 drivers: 17 ms less (11%), and 20 ms less than the A/A arm. The wall is about 13 to 15 ms lower.
- Two drivers: the code reads them as before, and the time is within the noise.
- **Seven drivers is the worst case, and it is a real loss: 9 ms slower (0 of 8) and 45 MB more.** The
  seventh driver reads four rows and the script uses one. A loop that stops at 11, 15 or 19 drivers
  has the same waste (not timed).
- I fixed the rule before this run: ship if `all` wins at least 12 of 16 pairs and beats the A/A median
  by 5 ms or more, the wall is no worse and `two` is not slower. All four hold.

### How often the loop follows the laps' order

`nemea_nm2_orders.py` replays the rules of the walk on the 11 cached 2025 sessions, without reading
telemetry:

| loop over | sessions where it reads ahead | rows from a window | rows read for nothing |
|---|---|---|---|
| the laps' order | 11 of 11 | 14 of 20 | 0 |
| `session.drivers` | 6 of 11 (rounds 2-5 race, round 4 qualifying, round 2 sprint) | 14 of 20 | 0 |
| `session.drivers` | 0 of the other 5 (rounds 1, 6, 7, 8 race, round 4 FP2) | 0 | 0 |

In those 5 sessions the laps are sorted by car number (as text, 1, 10, 12..., or in FP2 as a number), and `session.drivers` is
in classification order. The timings above come from one session, the round 4 race, where both orders are
the same. I found this after the timing run.

## Parity and tests

On the sandbox, on the final tree:

- `delphi_parity.py`: 0 of 133 pandas and 0 of 131 polars surfaces differ.
- `nemea_nm2_compare.py`, control against this tree: 0 of 272 frames differ.
- 194 tests pass: `test_nemea_nm1`, `test_nemea_nm2`, `test_elis_e4_huge_page_rows`, `test_frame_narrow`,
  `test_gortyn_g6_native_lz4`, `test_pergamon_contracts`, `test_thebes_contracts`.
- The timings are from before the last edit, which only drops the waiting rows in `clear()` and
  `invalidate()`.
- `ruff check`, `ruff format` and `ty check src/tif1` are clean.

## Verdict: PARTIAL

- In the timed session (2025 Bahrain race) the loop over all 20 drivers gets 17 ms faster (14 of 16
  pairs) for 13 MB more peak memory. The rule I fixed before the run is met.
- The loop in the hypothesis, over `session.drivers`, gets this in only 6 of the 11 cached sessions. In
  the other 5 it reads one row at a time, as before.
- A loop that stops right after a window starts loses (seven drivers: +9 ms, +45 MB).

**Recommendation: leave NM2 out** and take NM1 alone, unless 17 ms in the sessions where the orders match is
worth about 100 lines of state in `cache.py`. In the other 5 sessions every read pays an extra index query
for nothing (not timed on the final variant). The code is in the tree and works.

## Changelog text

- Pandas: a loop that reads the cached telemetry of all drivers in the order of the laps
  (`[session.car_data[d] for d in session.laps["Driver"].unique()]`) reads and decompresses the rows from
  the seventh driver on in groups of four on the worker threads. The 2025 Bahrain race takes 134 ms
  instead of 152 on a machine with 4 cores. A loop over `session.drivers` gains the same in sessions
  whose laps are stored in that order.

## Answers to REVIEW.md

- Must fix 1 (`Cache.clear` kept the rows read ahead): fixed. `Cache.invalidate("telemetry")` had the same
  fault, so it is fixed too. `test_rows_read_ahead_do_not_outlive_the_tier` now covers both, stores new
  rows after the wipe and reads them.
- Rows that wait after a loop stops early: not changed, see the notes.
- "Leave NM2 out": I agree, see the verdict.

## Notes for the integrator

- To merge NM1 without NM2, take `NM1.patch`, `test_nemea_nm1.py`, the edited
  `test_elis_e4_huge_page_rows.py` and `nemea_nm1_buffers.py`. Leave out `test_nemea_nm2.py` and the
  `nemea_nm2_*.py` tools: they need NM2's code or test only that.
- All timings are from the sandbox with 4 cores. The final variant has no laptop run.
- `NM1.patch` is NM1 without this change. NM2 is the rest of the `cache.py` diff: `_ROW_WALK_MIN_STEPS`,
  `_RowWalk`, `Cache._row_walk`, `Cache._row_order`, `Cache._walked_driver_row`, the call in
  `get_driver_merged_frame` and one line in `_release_resources`.
- When a loop stops early, up to three rows (about 18 MB) stay on the global cache until the next
  read out of order, a read of another session, or `close()`.
- To cover the other sessions the cache would have to know the order of `session.drivers` too. Computing
  it in `load()` can read the laps and the classification, so it needs its own measurement. Not tried:
  the time box is over.
- An out-of-order loop pays one index query per read. I did not time that for the final variant. With an
  earlier variant the reverse loop took 168 against 162 ms and four picked drivers 41.5 against 38.7 (A/A
  42.2).
- `DATA_REFERENCE.md` line 136 says that `session_laptimes.json` lists the drivers in alphabetical order. None of
  the 11 cached sessions does: 6 follow the classification, 5 the car number.
- No file overlaps with NM3 (`models.py`).
- Not run: the whole unit suite, the property suite, the perf gate.

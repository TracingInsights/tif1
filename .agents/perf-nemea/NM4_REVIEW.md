# Review of NM4 (24 December 2026, tree as of 10:38 IST)

Verdict: the code is ready. The report needs 1 point.

## Must fix

1. `.agents/perf-nemea/NM4.md:102`: the section "Checks" holds only `CHECKS_PLACEHOLDER`. The report says SHIP
   without a parity count, a result of `nemea_nm4_parity.py` or a list of the tests that ran. Fill it in, and say
   which arm was checked: the tree, or the tree plus the line in `core.py`. The line is what ships, so the parity
   run has to include it.

## Optional

- Changelog text: name the cost too. A script that reads the fastest lap of all drivers and then other laps of
  the same drivers is slower (94 -> 117 ms and 110 -> 132 ms, 0 of 8 pairs). The report says so, the changelog
  does not. Whether this trade is wanted is the integrator's decision. I found no wrong answer in it.
- No test covers the line in `core.py`: the fixture sets `memo.lap_clock` by hand. When the line is merged, add
  one assert that a new pandas `Session` has `_memo.lap_clock` set. Without it the qualifying gain could get lost
  and no test would fail.
- "A loop over filtered laps ... builds one payload lap before the rows": true when the loop goes driver by
  driver. A loop that takes the same lap number of every driver, then the next number, builds one payload lap per
  driver first. That is the 22 ms case of the table. Say it in the same sentence.

## Checked and fine

- Every cached lap of the 2025 Bahrain race and qualifying, built from its payload with and without `lap_clock`,
  against the lap from the row (1,631 comparisons): same values, dtypes, columns, index class, class and driver.
  Only the internal block layout differs, which nobody sees.
- After the lone lap: all laps of the driver, `pick_drivers(d).telemetry` and `fetch_all_laps_telemetry()` give
  the frames of a fresh session of the same tree that read no lone lap. (The comparison with the control is the
  author's parity run.)
- Writes into `to_numpy()`, `values` and `array` of every column of a lone lap do not reach the cached payload, and
  a new session gets a clean lap. The array copy is needed and it works.
- Payload missing, empty or without a clock: the row answers. No request is made, so offline is safe.
- The rule for "lone" cannot repeat itself: a driver takes the payload once, and never after a row was read.
- No threads, no new import in a polars session (the numpy import is inside the pandas-only path).
- `NM4_lines.patch` applies to the control. It fits NM12: a session that is unpickled runs `__init__`, which sets
  the hook again.
- With NM3: no shared state. Lone laps are not driver rows, so NM3's kept frames are not affected.
- Median and pair counts support the claims for the race loop, qualifying, one and two drivers, and memory.
  The report does not claim the walls that won 5 of 8.

## Second look (10:55 IST)

**Ready.** The section "Checks" is filled in, for the tree and for the tree plus the `core.py` line. The one test that
failed once (`test_a_process_that_froze_objects_keeps_them_frozen`) tests the garbage collector alone and does not run
the changed code. On the integration tree 20 lone laps equal the laps from the rows, and the loops after them give the
frames of a fresh session that read no lone lap.

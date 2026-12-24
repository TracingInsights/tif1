# Review of NM1 (24 December 2026, tree as of 09:50 IST)

Verdict: the code is ready. The report is not: 2 points, both in `.agents/perf-nemea/NM1.md`.

## Must fix

1. `NM1.md`, the lines `@@BOX@@` and `@@CHECKS@@`. The report says SHIP, but the sandbox table, the parity
   count and the test list are still placeholders. Two claims depend on them: "unchanged on one with free huge
   pages" (changelog text) and "same answers". Fill them in, or remove the claims.
2. `NM1.md`, changelog text: "`session.car_data` for all 20 drivers of a race: 703 -> 347 ms". The table says
   that this run used the prefault variant (`MAP_POPULATE`), which is not in the final code. No run of the final
   code gives 347 ms. Use a number of the final code: the buffer table (20 rows, 633 -> 83 ms on one thread), or
   `driver_tel` 82 -> 59 ms. Or measure `car_data[d]` with the NM1 patch alone, without NM2: the tree has both,
   and NM2 changes the same step.

## Optional

- `src/tif1/cache.py`, the `except` of `_decompress_row`: add `OverflowError`. A plain lz4 row whose header
  claims 2**63 bytes or more still raises `OverflowError: Python int too large to convert to C ssize_t` through
  the read. The control does the same. It is the same kind of fault as the `OSError` that you fixed.
- `test_a_corrupt_row_is_dropped` checks `_decompress_row` only. The changelog promises a cache miss. A test that
  cuts a stored row and calls `get_driver_merged_frame` and `get_telemetry_frames_batch` would hold that promise
  (my probe: control raises `OSError` in both, this tree gives `None` and `{}`).

## Checked and fine

- The rows now take the path that `control_nohuge` takes, and that every platform without huge pages took before.
- A truncated plain row, read three ways (merged, batch, sources): the control raises, this tree misses.
- `test_no_row_buffer_is_advised_for_huge_pages` can fail: with the control's code the mapping has the `hg` flag.
- No name of the removed code is left in `src/` or `tests/`. `IS_EMSCRIPTEN` and `Path` are still used in `cache.py`.
- `NM1.patch` applies to the control, holds no NM2 line and matches the tree apart from the NM2 parts.
- Threads, fork, Windows, macOS, Pyodide: no new code there. Polars sessions: no new import.
- The removed tests covered removed code only. The tests of the native decoder stay.

## Second look (tree and report as of 10:38 IST)

**Ready.** Both points are fixed. The placeholders are filled in, parity is 0 of 133 and 0 of 131, and the changelog
uses numbers of the final code. The new 24-round table shows that the change costs 6 to 10 ms in a 20-driver loop on
a machine with free huge pages, and the verdict and the changelog now say so. `OverflowError` is caught and the tier
test exists. Decision for the integrator: this is a trade (about 27 ms saved per row on fragmented memory against
about 0.5 ms lost per row on healthy memory), not a gain everywhere. The integrator's note of 09:31 IST that huge
pages win nothing on the sandbox does not hold for the real calls.

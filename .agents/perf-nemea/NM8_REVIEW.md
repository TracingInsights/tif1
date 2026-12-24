# Review of NM8 (24 December 2026)

Result: ready. Nothing must be fixed.
Update, 10:32 IST: optional points 1, 2 and 3 are fixed (a comment, a docstring and the fake frame in the test). No code line changed after the review. Still ready.

## Must fix

None.

## Optional

1. `src/tif1/core_utils/constants.py:23`: "pyarrow's thread pool is slower below ~200 000 telemetry rows" does
   not match the report. At 100,000 rows both ways are equal on the laptop (12.9 / 12.7) and on the sandbox
   (4.6 / 4.7), and at 200,000 the sandbox prefers threads slightly (6.3 / 6.5). Write "not faster up to
   ~100 000 rows".
2. `src/tif1/models_polars.py`, docstring of `to_pandas`: "1 128 laps took 20-45 ms instead of 1". The A/B gives
   11-12 to 2.3-2.7 ms on the laptop and 2-3.6 to 1.2-1.6 ms on the sandbox. Quote those.
3. `tests/unit/test_coverage_shims_and_utils.py:135`: the fake frame `bad_df` has no `height`, so
   `polars_to_pandas` now fails with `AttributeError` before it calls `to_pandas`. The test still passes, but it
   no longer tests a failing conversion. Add `height=1` to the fake (one word, for the integrator).
4. `NM8.md`: the JSON files now hold sandbox run 1 (`frame_ops`) and run 3 (flows and A/A). The flows of runs 1 and 2
   are only in the report, which says so. The verdict does not depend on them.

## Checked and fine

- The override against polars' own method, for 0, 1 and 1,128 rows: ints, floats, booleans, strings, durations,
  dates, time zones, categories, lists, structs, decimals and all-null columns, NumPy and Arrow dtypes, with
  `strings_to_categorical`, `split_blocks` and `zero_copy_only`. Equal frames, equal block layout, equal
  writable flags.
- Writing into the result does not change the polars frame (one-column float, int, bool, duration and date
  frames, where a shared buffer was possible).
- An explicit `use_threads` wins. Frames above 100,000 rows take the old route.
- pandas loads only inside the call. `constants.py` imports nothing heavy. No threads, memo or cache of its own.
- NM6 passes `use_threads=False` itself. Both changes together are harmless.
- The laptop table, sandbox runs 2 and 3, `frame_ops` run 1 and A/A run 3 match the JSON files (run 2 as it was at 09:52).
- `nemea_nm8_parity.py` compares with polars' own method with `use_threads=True` and stops at the first difference. The report says which
  walls are inside the noise.
- The tests compare with polars' threaded result and check the argument that is passed, so they fail without
  the change.
- Not run: the test suite, benchmarks, 3.11 to 3.15, Windows, macOS.

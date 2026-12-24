# NM8: polars `to_pandas()`

## Hypothesis

`laps.to_pandas()` on a polars session costs 345 ms on the first call and 38 ms on the second, for
1,128 laps. Convert column by column to avoid the 38 ms.

The 38 ms is not conversion work. polars builds a `pyarrow.Table` and calls `Table.to_pandas()`, which
gives the columns to pyarrow's thread pool. On the laptop (32 threads, busy) that takes 20-45 ms, with
one outlier of 182 ms. The same call with `use_threads=False` takes about 1 ms. No column-by-column
converter is needed: converting the 45 columns one by one costs more than the one-thread call.

## What changed

- `models_polars._TIF1Frame.to_pandas` (new override, so laps, telemetry and results get it): passes
  `use_threads=False` up to 100,000 rows. An explicit `use_threads` from the caller wins. It imports
  pandas through `import_promoted` (garbage collection off during the import), as pandas sessions do.
  Then it calls polars' own method.
- `core_utils/backend_conversion.polars_to_pandas`: the same thread rule.
- `core_utils/constants.SERIAL_TO_PANDAS_MAX_ROWS = 100_000`.
- `tests/unit/test_nemea_nm8.py`, `tools/perf/nemea_nm8_probe.py`, `tools/perf/nemea_nm8_parity.py`.

## Measurements

Fresh process, warm, offline, 8 interleaved pairs, medians in ms.

Laptop (32 threads, load 9-13, `PAUSED 0`):

| flow and step | control | candidate | pairs won |
| --- | --- | --- | --- |
| `frame_ops`: laps, first call | 394.9 | 314.9 | 8 |
| `frame_ops`: laps, second call | 11.2 | 2.3 | 8 |
| `frame_ops`: process wall | 733.6 | 663.2 | 8 |
| laps, first / second call | 384.6 / 11.6 | 336.2 / 2.7 | 5 / 8 |
| laps, wall | 665.5 | 602.9 | 7 |
| fastest-lap telemetry, first / second call | 407.1 / 18.8 | 379.9 / 2.5 | 6 / 8 |
| fastest-lap telemetry, wall | 743.7 | 658.1 | 7 |

Sandbox (4 cores). Three runs. Only run 1 started below load 1 (0.81). Runs 2 and 3 started at 2.4-3.0 and
about 2, so they do not meet the brief's rule. I waited 90 s for a quiet machine in run 3 and did not
get one. All three point the same way. Each cell is control -> candidate (pairs won).

| flow and step | run 1 | run 2 | run 3 |
| --- | --- | --- | --- |
| `frame_ops`: laps, first call | 184.9 -> 153.4 (8) | - | - |
| `frame_ops`: laps, second call | 3.6 -> 1.2 (8) | - | - |
| `frame_ops`: process wall | 341.4 -> 296.6 (8) | - | - |
| laps, first call | 172.1 -> 156.6 (8) | 188.1 -> 166.9 (8) | 219.5 -> 180.4 (8) |
| laps, second call | 2.2 -> 1.2 (8) | 2.1 -> 1.6 (6) | 2.0 -> 1.2 (6) |
| laps, wall | 308.4 -> 297.1 (7) | 334.4 -> 310.2 (7) | 367.2 -> 339.0 (6) |
| telemetry, first call | 172.8 -> 160.1 (7) | 182.6 -> 174.2 (5) | 231.6 -> 202.3 (7) |
| telemetry, wall | 312.5 -> 298.5 (5) | 331.9 -> 319.4 (6) | 377.1 -> 342.5 (6) |
| results, first call | 183.8 -> 158.1 (8) | 178.8 -> 176.6 (6) | 206.2 -> 178.5 (6) |
| results, wall | 324.6 -> 301.7 (6) | 331.2 -> 327.2 (6) | 367.0 -> 334.2 (7) |
| laps of each of 20 drivers, second pass | 29.9 -> 17.9 (8) | 25.8 -> 14.1 (7) | 24.6 -> 15.3 (6) |
| laps of each of 20 drivers, wall | 427.7 -> 411.9 (7) | 400.2 -> 366.6 (7) | 408.0 -> 383.5 (6) |

A/A (control against its copy, wall), sandbox:

| run | laps | telemetry | note |
| --- | --- | --- | --- |
| 1 | 356.8 -> 393.8 (2) | 366.4 -> 393.2 (3) | the copy probably had stale compiled files (not checked), load up to 2 |
| 2 | 364.8 -> 353.8 (7) | 323.2 -> 317.7 (4) | load 2.4-3.0 |
| 3 | 407.2 -> 390.7 (4) | 334.7 -> 333.6 (4) | load 1.9 |

So the A/A noise of the wall is up to about 4% (10% in run 1). A single wall gain of 4-9% on the sandbox is
not proof on its own. The second-call gains, and the `frame_ops` wall (13%, 8 of 8), are above the noise.

JSON files: `NM8_frame_ops.json` and `NM8_flows.json` hold sandbox runs 1 and 3, `NM8_aa.json` A/A run 3, and
`*_laptop.json` the laptop runs.

Where the first call goes (laptop, 6 fresh processes per arm, medians of pandas import plus conversion):
threads 364, one thread 348, one thread with the promoted import 321. What is left is the pandas import
(about 290) and 20-30 ms in the first Arrow allocation, while the kernel compacts memory
(`compact_stall` +9 per process). That is pyarrow's own pool. I did not touch it.

Threads against one thread by size (telemetry, 23 columns, medians of 12):

| rows | laptop threads / one | sandbox threads / one |
| --- | --- | --- |
| 700 | 7.2 / 2.8 | 1.4 / 0.7 |
| 20,000 | 6.4 / 4.8 | 2.7 / 1.8 |
| 50,000 | 11.4 / 7.0 | 2.9 / 2.7 |
| 100,000 | 12.9 / 12.7 | 4.6 / 4.7 |
| 200,000 | 19.0 / 12.9 | 6.3 / 6.5 |
| 400,000 | 15.5 / 24.2 | 9.7 / 11.7 |
| 864,112 | 31.8 / 53.0 | 20.2 / 24.6 |

So the limit is 100,000 rows. Larger frames keep polars' behaviour.

`backend_conversion.py`: `polars_to_pandas` with Arrow dtypes (its default) takes 1.2-1.9 ms on the laptop,
the same with and without threads, so the thread rule gains nothing there. With `use_pyarrow=False` the helper
makes the same polars call as the size table, so it should gain the same. I did not time the helper itself
in that mode. `pandas_to_polars` takes 2.7-3.7 ms (0.9-1.4 on the sandbox). That is under the 5 ms ceiling,
so I did not change it.

Parity (sandbox): 0 of 131 polars surfaces differ. `nemea_nm8_parity.py` compares 268 conversions of real
race, qualifying and practice frames with polars' threaded result (values, dtypes, index, class, block
layout, writable flags): 0 differ.

Tests (sandbox): 289 passed in `test_nemea_nm8`, `test_backend_conversion`, `test_coverage_shims_and_utils`,
`test_polars_session_wiring`, `test_parity_telemetry_ops`, `test_polars_without_pandas`, `test_mycenae_m5`,
`test_session_parity_fixes`, `test_telemetry_build_paths`. `ty` and `ruff format` pass. `ruff check` finds nothing in my files; its one error is
in `tools/perf/nemea_survey.py:215` (not mine).

## Verdict

SHIP. A repeated `to_pandas()` of the laps falls from 11-12 to 2.3-2.7 ms on the laptop (8 of 8 pairs) and
from 2-3.6 to 1.2-1.6 ms on the sandbox. The first call in `frame_ops` falls by 80 ms on the laptop and by
31 ms on the sandbox (8 of 8 each), and the process wall by 10% and 13% (8 of 8 each). The output is identical.

## Changelog text

> `to_pandas()` on polars laps, telemetry and results no longer goes through pyarrow's thread pool for
> frames of up to 100,000 rows, and loads pandas faster on the first call. The result is unchanged.
> `use_threads=True` restores the thread pool.

## Notes for the integrator

- REVIEW.md: done. Final runs, parity, tests, lint and types ran on the sandbox, and my waiting laptop jobs
  were cancelled. The laptop numbers above are from before the move. Not all of them are 8 of 8.
- Review, optional points: 1 and 2 (comment and docstring) fixed. 3 fixed: the fake frame in
  `tests/unit/test_coverage_shims_and_utils.py` has a `height`, and the test now checks that the message is that
  of the failing conversion. 4 fixed: `NM8_flows.json` now holds run 3. The run 2 numbers and the run 1 flows
  are only in this report.
- `box_run.py` returns 124 with no output when a job waits in the queue for more than 9 minutes: the test
  for "timed out" in the client's text does not match. The job itself goes on. Its log is still there with
  `instabox jobs logs`.
- The gain depends on the core count and the load. The laptop shows the most.
- A plain polars frame (the result of `laps.filter(...)`, `select`, `group_by`) still uses polars' method
  and its threads. Patching polars is out of the question. A user can pass `use_threads=False`.
  A line in `docs/concepts/backends.mdx` could say so.
- Why the pool is slow was not proven. Contention between its threads is likely. The numbers above only
  show that the pool is the cost.
- Lines for `tools/perf/README.md` (I did not edit it, to avoid a merge conflict):
  - `nemea_nm8_probe.py`: where the time of `to_pandas()` goes. `first ARM KIND` splits the first conversion,
    `sizes` compares threads and one thread, `back` times the `backend_conversion` helpers, `--child KIND polars`
    is a flow for `mycenae_ab.py --survey`. Pitfall: `first` and `sizes` call pyarrow or pass `use_threads`
    themselves, so they do not show the library's own choice. Use the A/B for that.
  - `nemea_nm8_parity.py`: compares the model frames' `to_pandas()` with polars' own on real cached sessions.
    It takes no arguments. Pitfall: it needs the warm cache (2025 round 4 race and qualifying with telemetry, FP2).
- No new private API, so no seam entry. A polars session still loads pandas only inside the call (tested).
- `models_polars.py` is also NM5's file. My change is two import lines, one `TYPE_CHECKING` import and one
  method in `_TIF1Frame`.
- `models.py` (`Driver.get_lap` fallback) converts one plain polars row with threads. Not my scope.
- Not run: the whole unit suite, the property suite, the perf gate, pandas parity (no pandas path changed).

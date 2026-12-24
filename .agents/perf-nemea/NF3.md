# NF3: pandas `fetch_all_laps_telemetry()` against its floor

24 December 2026. Control: `control_nohuge`. "Sandbox" is the 4-core instabox machine, whose memory is
healthy. "Laptop" is the 32-thread laptop with fragmented memory. The laptop numbers were taken before
the 09:46 rule, outside the lock, with other work running.

## Hypothesis

The gap between a warm `fetch_all_laps_telemetry()` (20 rows, 1,128 laps, 123 MB) and reading,
decompressing and widening the same rows is the 1,128 frame builds and the garbage collector.

This is only partly right. The collector costs nothing: one collection in the whole call. The frame builds
are 12-16 ms. The larger part is the decode of the 20 rows on the calling thread (34 ms), and more than
half of that is one column, `DriverAhead`.

## The floor and the gap

`tools/perf/nemea_nf3_split.py`, sandbox, fresh processes, 9 rounds, medians in ms. The floor arm imports
pandas, reads the 20 rows with 4 `blobopen` readers, decompresses and widens them on 8 threads.

| part of the call (calling thread) | control |
| --- | --- |
| list of laps | 1.3 |
| index query and submitting the reads | 3.1 |
| waiting for rows | 5.1 |
| decode: `DriverAhead` as a string column | 18.0 |
| decode: one-time check of the pandas block route | 7.4 |
| decode: the rest, mostly the three object columns | 8.6 |
| 1,128 frame builds | 12.5 |
| sum of the parts / measured call | 56.0 / 56.9 |
| the same work in the floor arm | 26.9 |

The gap is about 30 ms of the call. The calling thread is the critical path: it waits only 5 ms for rows.

## What changed

Nothing in `src/`: it is identical to `control_nohuge`. No variant passed the round's rule.

The tree adds the probe `tools/perf/nemea_nf3_split.py` (one line in `tools/perf/README.md`, usage in its
docstring), this report and `NF3_optional.patch`.

The optional patch is variant A, one function (`frame_codec._decode_str`) and its unit test. It gives
pyarrow's system allocator to the four Arrow allocations of the string column (codes, mask, dictionary,
`take`), which now use pyarrow's default pool (mimalloc). `cache.py` already uses the system allocator for
the row buffers for the same reason. No process-wide setting changes and no new import. On fragmented
memory the default pool stalls in the kernel: single `take` calls took 5-13 ms on the calling thread, nearly
all of it system time.

## Measurements

Final comparison, sandbox, 20 interleaved rounds, medians in ms. "Won" counts the rounds below the control.

| arm | call | won | wall | won |
| --- | --- | --- | --- | --- |
| control | 54.9 | | 280.9 | |
| A/A (copy of the control) | 53.7 | 13/20 | 284.6 | 8/20 |
| A: system allocator (the optional patch) | 53.7 | 10/20 | 278.7 | 11/20 |
| C: A + string column in the workers + early check | 55.1 | 10/20 | 281.3 | 11/20 |
| floor | 24.6 | 20/20 | 250.3 | 18/20 |

On healthy memory A changes nothing.

Laptop, fragmented memory, fresh processes, decompression inline on one thread:

| step, 20 rows | default pool | system allocator |
| --- | --- | --- |
| string column | 41.3 (7 runs, 31.9-62.5) | 14.4 (5 runs, 13.4-27.8) |
| system time inside it (2 runs each) | 22.9 and 27.0 | 8.0 and 6.0 |
| whole inline call, 2 alternated pairs | 242 and 243 | 198 and 209 |
| whole inline call, other runs, not alternated | 252 and 241 | 386, 213 and 243 |

The step is faster in every run. The whole call is not clearly faster: the last line shows no gain.
**The normal threaded call was never compared on fragmented memory**, because laptop runs were stopped
before that job started. So a gain for users there is not shown.

Checks, on the sandbox, on the tree of variant C, which contains A unchanged:

- Parity: 0 of 133 pandas surfaces differ. All 1,128 frames have the same values, dtypes and block types.
- Tests: `test_nemea_nf3.py`, `test_delphi_d9_row_reads.py`, `test_cache_codec.py`, `test_frame_narrow.py`,
  `test_elis_e5_prefetch.py`: 65 passed, 1 failed. The failure was wrong test data in a test of variant B,
  which is gone with B. The tests of A passed.
- `ty`: clean. `ruff`: nothing in `src` or `tests`. It reports `tools/perf/box_run.py`, which is not mine, as
  unformatted.
- The final tree and the patch on its own were not checked again. The patch applies cleanly.

## Tried and rejected

- **B. The string column built in the decompression workers.** It is the only part of the decode that runs
  without the GIL, so this is not the full decode that D4 rejected. The decode on the calling thread fell
  from 43 to 14 ms, but the wait for rows rose from 8 to 33 ms, and the call went from 67 to 77 ms (11
  rounds, sandbox under load). The likely reason is that with 4 cores the total CPU work is the limit,
  not the thread it runs on; I did not test that. B was not measured on a machine with more cores.
- **C. B, plus the one-time pandas check moved into the wait for the first row.** 10 of 20 rounds in the
  table above; in a second run of 9 rounds the call was 62.7 against 55.4 ms (1 of 9).
- **String column from runs of equal codes** (about 400 runs per row): 7.1 against 7.3 ms for 20 rows.
- **Object columns filled another way** (`fill`, broadcast copy, `repeat`, tiles): 0.39-0.96 ms per row
  against 0.40.
- **`LapNumber` column filled per lap**: 48 against 22 us per row.
- **A leaner frame builder.** Leaving out any one of the 9 blocks saves 1-3 ms per 1,128 frames. No single
  change reaches 5 ms.

## What is left and why

- `DriverAhead`, 12-18 ms: 0.6 ms per row in pyarrow's `take`, mostly writing new memory.
- Object columns, about 7 ms: 131,000 Python references per row. They need the GIL.
- Frame builds, 12.5 ms: about 11 us per frame for 9 blocks and a manager, all pandas constructors.
- The one-time check, 4-7 ms: `pandas_blocks._probe_direct_blocks`. See the notes.

None of these goes away in Python with the same frames. NF7 (one native call per row) is the place to look.

## Verdict

**REJECT.** No variant beats the control: A won 10 of 20 calls and 11 of 20 walls, C 10 and 11, and the
identical copy 13 and 8. The gap to the floor stays at about 30 ms of the call.

`NF3_optional.patch` is a robustness idea, not a speed-up. Consider it together with NM1, which removes the
same kind of stall from the row buffers. It needs an A/B of the threaded call on fragmented memory first.

## Changelog text

None.

## Answers to REVIEW.md

- Sandbox, two queues, stop using the laptop: all final numbers are from the sandbox. My laptop jobs were
  stopped before they produced anything. The laptop numbers above are small probes from before 09:46.
- Cancelled jobs: sent again as one timing and one check. A last check of the reduced tree was cancelled by me,
  because `src/` went back to the control.
- "Stop if the gap is under 3% or 5 ms": the gap is about 30 ms, so I went on.
- Load average: no timing was repeated because of its load.

## Notes for the integrator

- Nothing to merge in `src/`. The `_HUGE_PAGE_ROWS` line in `cache.py` is the round's switch, not mine.
- `_probe_direct_blocks` also stalls on the laptop: 9-29 ms, against 5-8 ms with
  `ARROW_DEFAULT_MEMORY_POOL=system` (5 runs each, a diagnosis only). Building its string array from the
  system allocator did not help (one of 5 runs still took 95 ms). I did not find the exact cause. The file
  is in NF1's scope, so I left it alone.
- The key order of the returned dictionary follows the order in which the rows finish decompressing. The
  control started with ALB in one run and with BEA in another. This is not new, and I did not change it. A
  user who iterates over the result can see the drivers in another order from run to run.
- Not run: the whole unit suite, the property suite, the perf gate, and any polars check. A polars session
  does not reach the function in the patch.

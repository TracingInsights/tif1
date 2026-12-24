# NF1: pandas `get_session` + `laps` + `results` against `import pandas`

## Hypothesis

A warm pandas script that opens a session and reads `laps` and `results` should cost little more than
`import pandas`. Write down the floor, name every part of the gap, and remove the parts tif1 owns.

## The floor

`import pandas` alone is not the floor. It costs 75 to 100 ms more than the same import inside tif1
(sandbox and laptop), mostly at exit, because tif1 freezes the heap at exit (Delphi D1) and imports pandas without garbage
collection (Naxos N10). The fair floor does both. `tools/perf/nemea_nf1_split.py` measures it.

Laptop (32 threads, load about 11, fragmented memory), 24 December 2026, 8 rounds, `PAUSED 0`,
whole-process wall in ms:

| arm | median | minimum |
| --- | --- | --- |
| start Python | 34 | 30 |
| plain `import pandas` | 541 | 445 |
| fair floor (`pandas_gc`) | 441 | 393 |
| fair floor + read, decompress and decode the rows the script needs | 453 | 403 |
| the script, control | 521 | 459 |
| the script, candidate | 459 | 425 |

## The gap in parts

Laptop, control and candidate in the same run, medians in ms.

| part | control | candidate |
| --- | --- | --- |
| tif1 modules (after pandas is loaded; 12.1 in one run on the sandbox) | 20.5 | 20.1 |
| `get_session` without the pandas import (2.8 of it: event lookup) | 3.3 | 3.3 |
| `laps` (SQLite open 0.6, laps row 1.9) | 3.3 | 3.3 |
| `results`: Ergast lookup (2.9 of it: four `ergast` modules) | 3.9 | 3.9 |
| `results`: merge, typed columns, order | 1.0 | 1.0 |
| **`results`: the frame** | **27.3** | **1.8** |
| `results`: rest | 0.5 | 0.8 |
| sum | 59.8 | 34.2 |

The parts were timed inside the process. About 2 ms are counted twice (the import of `events` is in the first two
rows). The walls do not confirm the sum closely: the candidate's median is 18 ms above the fair floor and the
control's 80, because `import pandas` alone moves by tens of ms between runs on this laptop.

The frame was the largest part and the only one above 5 ms that sits in one place. Its cost is not the
frame. pandas turns the driver numbers and the column names into `str` indexes with `pyarrow.array`.
The first call of a process does two things:

- It imports `pyarrow.pandas_compat` and `pyarrow.vendored.version`: 4.2 ms.
- It makes the first allocation in Arrow's default memory pool. That pool asks the kernel for huge
  pages. With fragmented memory the kernel compacts memory inside the page fault: 6 `compact_stall`
  per control process, 0 per candidate process. This took 5 to 33 ms per process in the probes. With
  Arrow's system pool the same call takes 0.24 ms. On the sandbox, where memory is healthy, the whole
  first call costs about 2 ms.

## What changed

`src/tif1/core_utils/ergast_results.py` only:

- `_str_index(labels)` builds the same `str` index from two Python buffers
  (`pa.LargeStringArray.from_buffers`). It needs neither the import nor the pool. It hands over to
  `pd.Index` when `str` is not stored in Arrow, for an empty list and for a lone surrogate.
- `_results_frame_from_rows` uses it for the row index and for the column names. The columns are
  numbered while the frame is built, because a dict of names would convert them with pyarrow.

No process-wide setting changes, and no private API is used.

New files: `tests/unit/test_nemea_nf1.py`, `tools/perf/nemea_nf1_split.py`.

### Why this is not M13 or M20 again

Mycenae M13 and M20 saw the same first call from other steps. They rejected a fix because `results`
then paid the cost. M13 noted that a script that reads results and no telemetry could gain here. That
is this script. The cost still moves when a later step makes an Arrow string array. See below.

## Measurements

Interleaved fresh processes, `delphi_warm_ab.py --workloads results` (this is the script). Medians in ms.
Laptop runs: `PAUSED 0`; the 32-pair run ended at about 09:47, as the laptop was being closed to workers. A/A is the control against a copy of itself.

| where | run | step | control | candidate | pairs won |
| --- | --- | --- | --- | --- | --- |
| laptop | A/B, 32 pairs | `results` | 42.8 | 7.1 | 32/32 |
| laptop | A/B, 32 pairs | wall | 499.9 | 471.3 | 26/32 |
| laptop | A/B, 12 pairs | `results` | 33.0 | 7.4 | 12/12 |
| laptop | A/B, 12 pairs | wall | 508.8 | 472.4 | 7/12 |
| laptop | A/A, 12 pairs | `results` | 28.9 | 22.8 | 6/12 |
| laptop | A/A, 12 pairs | wall | 530.9 | 533.2 | 6/12 |
| sandbox | A/B, 24 pairs | `results` | 6.6 | 4.4 | 24/24 |
| sandbox | A/B, 24 pairs | wall | 241.6 | 237.7 | 14/24 |
| sandbox | A/A, 24 pairs | `results` | 6.5 | 6.2 | 16/24 |
| sandbox | A/A, 24 pairs | wall | 242.8 | 245.0 | 15/24 |

With fragmented memory the script gains 29 ms of the wall (5.7%). With healthy memory it gains 2.2 ms (0.9%).
That is below the round's limit, and the sandbox wall does not show it.

Other scripts, sandbox, 8 pairs, wall:

| workload | control | candidate | pairs won |
| --- | --- | --- | --- |
| `load_only` | 242.6 | 236.3 | 4/8 |
| `driver_tel` | 259.6 | 260.5 | 3/8 |
| `quali_split` | 256.4 | 250.3 | 4/8 |
| `notebook` | 379.8 | 377.3 | 6/8 |

The walls neither gain nor lose clearly: they need the conversion in another step. When an earlier step already made it,
`results` does not get faster. It went from 4.2 to 4.2 (`load_only`) and from 4.5 to 4.9 (`quali_split`, 3/8)
on the sandbox, and from 6.9 to 7.1 (`load_only`, 1/8) on the laptop. So the new code may cost a few tenths of
a millisecond there.

An earlier sandbox run at load 2.3 to 3.3 gave a wall of 257 against 273 (6/16). Its files were replaced
by the 24-pair run.

### Where the cost moves

Candidate, laptop, one process each, first step after `results`:

| next step | uses pyarrow's converter or pool |
| --- | --- |
| `results.loc["1"]`, `results["Abbreviation"]`, `results.iloc[0]`, `laps.groupby("Driver")["LapTime"].min()` | no |
| `results[[...]]`, `laps.pick_drivers`, `laps[laps["Driver"] == "VER"]`, `get_driver`, `weather_data`, telemetry | yes |

`results` + `pick_drivers("VER")` together, median of 5 single processes: 36.8 ms control, 25.0 ms
candidate (`results` 32.5 -> 7.5, `pick_drivers` 2.8 -> 17.7). This is a small probe, not an A/B.
A script that calls `load()` with its defaults pays in `load()` (weather and race control), so it gains
nothing.

### Checks

- `delphi_parity.py` on the sandbox: 0 of 133 pandas and 0 of 131 polars surfaces differ.
- Results of 13 cached sessions, control against candidate: 2025 races 1 to 8, qualifying, FP2, sprint,
  Monaco 1998 and Monza 2010. Values, dtypes, index and column types, string storage, block layout and
  `repr` are the same.
- 201 tests passed on the sandbox: `test_nemea_nf1`, `test_session_ergast`, `test_session_parity_fixes`,
  `test_delphi_d7_driver_fast_paths`, `test_polars_session_wiring`, `test_polars_without_pandas`.
- ruff check (`src tests tools`), ruff format (the three files) and ty (`src/tif1`): clean.
- The timings ran before the last edit of `_str_index`, which only names the class through an `Any` variable for
  ty. Parity, tests and lint ran after it. The 13-session comparison ran before it, on the laptop.

## What is left and why it stays

34 ms on the laptop over the fair floor, in more than 30 pieces. None reaches 5 ms or 3% of the wall.

- tif1's modules: 23 ms with the `ergast` ones. A split per module gives 22 ms for 37 modules. About
  half is reading and unmarshalling the bytecode, which grows with the size of the code. Largest:
  `core` 2.7, `models` 2.2, `tif1` 2.0, `cache` 1.8, `events` 1.5, `models_shared` 1.3, `helpers` 1.1,
  `ergast.structure` 1.0. 1.8 ms of the first module is a one-time cost of the first unmarshal after
  pandas, whatever the module is.
- Statements that could be deferred: the dataclasses of `models_shared` and `events`, the patterns of
  `ergast.structure`, the `zstandard` import. I estimate 2 to 3 ms together. That is below the limit, and
  `DO_NOT_RETRY.md` already lists it.
- `sqlite_open` 0.6, `laps_row` 1.9 (the bytes floor has the same read), event lookup 2.8 (2.0 is the
  import of `events`), merge and columns 1.0, results frame 1.8 (33 `Series` and one `DataFrame`).
- Exit: 49 to 56 ms for start and exit together against 34 for a bare Python. It is module teardown (Naxos N5).

## Verdict

**SHIP**, as a fix for machines with fragmented memory. `results` won 32 of 32 pairs there (42.8 -> 7.1 ms) and
the wall 26 of 32 (-5.7%). On the quiet sandbox `results` won 24 of 24 pairs, by 2.2 ms, and the wall is
unchanged. If the round counts only sandbox walls, this is a REJECT by size.

The rest of the gap stays. No part of it is worth a change.

## Changelog text

Pandas `session.results` no longer runs pyarrow's first string conversion of the process. On a machine
with fragmented memory that conversion took 5 to 35 ms; on one with free memory about 2 ms. A later step
that builds an Arrow string array (`pick_drivers`, a comparison on a `str` column, telemetry) still pays
for the memory pool.

## Notes for the integrator

- Overlap: only `ergast_results.py::_results_frame_from_rows` and the new function above it.
- Follow-up outside my scope: `core_utils/session_state.py` lines 789 and 950 build the race-control and weather
  tables with `pd.DataFrame(columns)`. The same helper there (M20 wrote it) would let `load()` + `laps` +
  `results` skip the conversion too. M20 lost because `results` paid instead; that reason is gone. In a
  probe the first `weather_data` after `results` took 14.7 ms and pulled the conversion in. I did not
  measure the change.
- `pandas_blocks._shared_column_index` (`pd.Index(list(columns))`) is the first Arrow user of a telemetry
  frame. Telemetry needs the pool anyway for `DriverAhead`, so I expect only the 4 ms import there. Not measured.
- The fair floor and the module arm have laptop numbers only. Two sandbox runs of the split tool failed, because
  the sandbox held an older copy of the tool. The first sandbox split gave: event lookup and session 1.9, `laps` 2.3,
  `results` 6.8 -> 4.7 (frame 3.4 -> 1.2, Ergast lookup 2.4), SQLite open 0.6.
- `box_run.py --get` can bring an older file back when several jobs of one ID are queued. Compare after a pull.
- `FLOOR.md` compares with a plain `import pandas`. That is why tif1 looks faster than its floor there:
  the exit freeze, more than the garbage collector during the import.
- Risk: `ArrowStringArray` and `from_buffers` are public (the pandas stubs miss the `dtype` argument), but if pandas changes how it
  infers `str` labels, `test_nemea_nf1.py` fails first.
- Not run: the whole unit suite, the property suite, the perf gate, any Python other than 3.13.

## Answers to `REVIEW.md`

- Sandbox: final A/B, A/A, parity, tests, lint and types ran there. The laptop numbers were
  taken before or just as the 09:46 rule came; they are the only ones that show fragmented memory.
- Gap on the sandbox: `FLOOR.md` gives 7 ms for `laps` and `results`, 3% of the wall. The change takes 2.2 of it.
- Load waits and polling of the sandbox: removed from my commands.

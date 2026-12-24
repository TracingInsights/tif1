# NF5: one fastest lap with telemetry

Script: `get_session(2025, 4, "R")`, then `laps.pick_drivers("VER").pick_fastest().get_telemetry()`.
Control: `control_nohuge`. NM9 rewrote `pick_drivers`, so the useful comparison is NM9 against NM9 + NF5.

## Hypothesis

The gap between this script and its floor is in the split read, the decode, the merge and the lap join.

That is wrong for the script as written. The lap comes from its own cached payload (57 KB, one row), so there is
no driver row to read and nothing to merge or join. On pandas the gap is the one-time set-up of pyarrow:

- **The default memory pool.** The first allocation from pyarrow's mimalloc pool maps an arena and asks for
  huge pages. On fragmented memory the kernel compacts inside that page fault. Six fresh processes on the
  laptop: 4 to 65 ms for the first allocation, all of it system time, 3 to 5 `compact_stall` each. The second
  allocation takes 0.05 ms.
- **The pandas shim.** The first `pa.array` of a process imports `pyarrow.pandas_compat` and
  `pyarrow.vendored.version` (regular expressions): 2 to 3 ms.

tif1 needs both only for the first telemetry frame: the `DriverAhead` strings, the column Index and the probe
of the direct block route. In the control `pick_drivers` pays them (`isin` on a category column). NM9 removes
that `isin`, and then `get_telemetry` pays them. NM9 alone moves this cost, it does not remove it.

## What changed

- `core_utils/pandas_blocks.py`: `_str_array(labels, codes)` builds the `str` column over numpy buffers and
  gathers it with `pc.take(..., memory_pool=pa.system_memory_pool())`. `_str_index(columns)` uses it for a
  column Index, only when pandas itself would give an Arrow `str` Index. `_shared_column_index` and
  `_probe_direct_blocks` use both.
- `core_utils/helpers.py`: `_arrow_string_column` calls `_str_array`. `_arrow_strings_from_codes` is gone.
- `tests/unit/test_nemea_nf5.py`: 21 tests.
- `tools/perf/nemea_nf5_split.py`: floor, time per step and A/B of this script.

Only public pyarrow and pandas calls are used, so there is no new seam entry. No setting of pyarrow, pandas or
the process is changed. Nothing changes for polars: that path does not touch this code.

## Measurements

`pick_to_tel` is `pick_drivers` + `pick_fastest` + `get_telemetry`. Medians in ms, fresh processes, interleaved.
"sandbox" is the 4-core machine with healthy memory. "laptop" is the 32-thread machine with fragmented memory
(taken before the laptop was closed for measurements, `PAUSED 0`, load 12.6).

| Run | Step | Control | A/A | Candidate | Pairs won |
| --- | --- | --- | --- | --- | --- |
| laptop, NM9 against NM9 + NF5 | `get_telemetry` | 22.5 | 25.8 | 5.7 | 10 of 10 |
| laptop, same | `pick_to_tel` | 24.0 | 27.3 | 7.3 | 10 of 10 |
| laptop, same | wall | 509 | 499 | 513 | 4 of 10 |
| sandbox, NM9 against NM9 + NF5 | `get_telemetry` | 5.6 | 5.8 | 3.4 | 14 of 14 |
| sandbox, same | `pick_to_tel` | 6.7 | 7.0 | 4.4 | 14 of 14 |
| sandbox, same | wall | 248 | 239 | 237 | 9 of 14 |
| sandbox, `control_nohuge` against NF5 alone, `pick_driver` | `pick_to_tel` | 7.3 | 6.8 | 4.5 | 10 of 10 |
| sandbox, same | wall | 232 | 237 | 232 | 6 of 10 |

No wall gain is proven on either machine: the A/A arms move the wall by 5 to 10 ms, more than the gain on the
sandbox. The win is a phase win, 2.3 ms on healthy memory and about 17 ms on fragmented memory.
The JSON files are `NF5_ab_nm9.json` (laptop), `NF5_box_nm9.json`, `NF5_box_control.json` and
`NF5_box_load.json`.

### Floor and split (sandbox)

`floor_import` starts Python and imports the library. `floor_lap` also reads the laps row and the one payload
row, decompresses both and parses the payload, without tif1.

| | pandas | polars |
| --- | --- | --- |
| `floor_import` | 288 | 132 |
| `floor_lap` | 314 | 148 |
| tif1, control | 262 | 138 |
| tif1, NM9 + NF5 | 255 | no change |

The script is already below `floor_lap`, because tif1 imports the library with fewer garbage collections.

| Part | pandas control | pandas NM9 | pandas NM9 + NF5 | polars control | Owner |
| --- | --- | --- | --- | --- | --- |
| Python start | 25.9 | 26.1 | 25.2 | 26.4 | none |
| `import tif1` | 7.1 | 7.3 | 6.9 | 7.3 | NF1, NF2 |
| `get_session` (imports the library) | 198.0 | 201.3 | 196.6 | 86.3 | NF1, NF2 |
| `laps` | 2.4 | 2.4 | 2.4 | 4.1 | NF1, NF2 |
| `pick_drivers` | 3.9 | 0.5 | 0.5 | 0.5 | NM9 |
| `pick_fastest` | 0.7 | 0.6 | 0.6 | 0.2 | NM9 |
| `get_telemetry` | 3.2 | 5.4 | 3.3 | 1.9 | NF5 |
| exit | 20.0 | 18.8 | 18.8 | 9.0 | NF1, NF2 |

Inside `get_telemetry`, pandas with NF5 / polars: payload read, decompress and decode 0.7 / 0.7; lap clock
0.3 / 0.2; frame build 2.0 / 0.8, of which the probe of the direct block route is 1.2 on pandas; binding to the
session 0.1 / 0.0. The parts of a column are medians, so they add up to the wall only roughly.

`FLOOR.md` asks to stop under 3% of the wall or 5 ms. Pandas has 4.4 ms left in the three steps and polars 2.6, so I
stopped. What is left and why it stays: the probe guards a private pandas API, so it stays. Every other part is below
1 ms. Nothing was changed for polars.

### After `load()`

`load()` builds the weather and race-control tables with `pd.DataFrame(dict)`. Those two column Indexes use the
pool and the shim, so NF5 alone gains nothing after `load()` (`pick_to_tel` 3.8 against 4.1, 3 of 10).
`NF5_load_tables.patch` fixes both builds in `core_utils/session_state.py`. That file is outside my scope, so
the patch is not applied. On the sandbox, NM4 + NM9 against NM4 + NM9 + NF5 + patch: `load` 7.5 to 6.0 (9 of
10), `pick_to_tel` 3.8 to 3.3 (9 of 10), about 2 ms together. The wall was 234 against 244 (3 of 10); the
difference is in `get_session` and in the start of Python (24.0 against 25.5), which run none of the changed
code. I read it as noise, but the patch does not meet the round's rule and needs a repeat. The tables of a race and a qualifying session had the same values, dtypes and blocks. The effect on
fragmented memory was only seen in single runs: no A/B.

### Checks

All on the sandbox, on this tree (without NM9):

- Pandas parity: 0 of 133 surfaces differ. Polars parity was not run, because no polars path changed.
- Tests: every unit file that names the changed helpers or the frame codec, plus the seam and polars-without-pandas
  files: 960 passed, 18 skipped, 1 failed. The failure is
  `test_private_seams.py::test_the_canary_installs_every_seam_package`: it reads
  `.github/workflows/upstream-canary.yml`, which `box_run.py` does not send (`FileNotFoundError`). It needs a run in
  a full checkout.
- `ruff check`, `ruff format --check` and `ty check`: pass.

On the laptop, the new builder was compared with `pa.array(...).take(...)` on six label sets (also empty and non-ASCII), eight
lengths from 0 to 60,000, with and without missing values: same type, values, null count, chunks and pickle
result. Speed per column of 712 rows: 24.8 us against 25.8. A first version that gathered with numpy was up to
three times slower on long columns and was dropped.

## Verdict

SHIP, together with NM9. The limits:

- On healthy memory (sandbox) it saves 2.3 ms, about 1% of the wall. That alone is under the round's limit of 3%
  or 5 ms.
- The case rests on fragmented memory (laptop): `pick_to_tel` 24.0 to 7.3 ms, 10 of 10. No wall gain is proven.
- Without NM9 I expect no gain with `pick_drivers`, because its `isin` pays the cost first (not measured).
  `pick_driver` gains without NM9 (10 of 10).
- After `load()` there is no gain without the extra patch.

Why with NM9: without NF5, part of NM9's first-call gain comes back in `get_telemetry` (3.2 to 5.4 ms).

The gain is gone as soon as a script does something else that needs the pool: `s.results` (NF1 fixes that one),
row filters, a column subset, a new column, `describe()`, `to_csv()`. `add_distance()`, reading a column and
a plot do not need it.

## Changelog text

For NM9 and NF5 together:

> Pandas: in a new process, selecting a driver's fastest lap and reading its telemetry without `load()` first
> takes 4.4 instead of 7.9 ms. The first telemetry frame no longer uses pyarrow's default memory pool, whose
> first allocation can stall for much longer when the system's memory is fragmented.

The 17 ms of the laptop compare NM9 with NM9 + NF5. There is no laptop A/B against a released version.

## Notes for the integrator

- `helpers.py` and `pandas_blocks.py` are outside the functions my section names. The cold frame builds and the merge
  of `fetch_all` share these helpers. The builder has the same speed there, but I ran no A/B of those flows.
- Apply together with NM9. No other tree changed `pandas_blocks.py` or these lines of `helpers.py` when I looked
  (09:35 IST).
- NF1 has its own `_str_index` in `ergast_results.py` for the same reason. One copy is enough: it can import
  the one in `pandas_blocks.py`, which takes the same list of labels.
- `NF5_load_tables.patch` needs NF5. It is promising but unproven (see "After `load()`"). `load()` is in most
  scripts, and together with NF1 a script with `load()`, `results` and one lap may then not touch the pool at
  all. I did not test that sum.
- NM4's `lap_clock` line in `core.py` is needed too. Without it the lap's clock columns are inserted later, and
  each insert uses the pool.
- `_probe_direct_blocks` now builds its string column and column Index with the new helpers, so it no longer
  compares the shared Index with pandas' own. `test_str_index_equals_the_pandas_index` does that instead.
- `native/` and polars are untouched.
- Not run: the whole unit suite, the property suite, the perf gate, Windows, macOS, Pyodide, pandas or pyarrow
  versions other than 3.1.2 and 26.0.1.
- `REVIEW.md`: the measurements moved to the sandbox as asked. The laptop table above is from before the stop.
- The sandbox folder `/data/home/nemea/NF5` (with `out/`) can be deleted.

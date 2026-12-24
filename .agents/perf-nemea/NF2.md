# NF2. Polars: `get_session` + `laps` + `results` down to the floor

All numbers are from the sandbox (4 cores), warm cache, offline, fresh processes, 24 December 2026, unless a
line says "laptop".

## Hypothesis

A warm polars script pays for more than `import polars`, the bytes it reads and their decoding. Name
every part of the gap and remove the parts that tif1 owns.

## The floor

20 interleaved rounds, median (minimum) in ms, `tools/perf/nemea_nf2_phases.py`:

| arm | wall |
| --- | --- |
| Python alone | 18 (15) |
| `import polars`, as a user writes it | 127 (115) |
| `import polars` as tif1 does it: collector off during the import, frozen at exit | 98 (90) |
| floor: the same, plus read, decompress and decode the four cache rows | 104 (94) |
| tif1 script, control | 117 (113) |

The script is already about 10 ms faster than a plain `import polars` alone. `FLOOR.md` shows the same.
The fair floor uses the two collector tricks that tif1 already has. Against it the gap is about 13 ms (11%).

Phases of the control script, polars imported first: start 14.4, polars 78.6, `import tif1` 0.5,
`get_session` 10.6, `laps` 3.9, `results` 3.7, exit 7.6. The sum is 119.3 and the wall 119.6. tif1's own
part (`import` to `results`) is 18.6 ms.

tif1's own part, split into parts that do not overlap (median of 11, ms):

| part | control | candidate |
| --- | --- | --- |
| read and unmarshal bytecode (nearly all tif1's) | 6.5 | 6.0 |
| find the modules and run their bodies | 5.7 | 3.9 |
| import sqlite3 | 1.1 | 0.9 |
| laps row: read, decompress, decode | 1.0 | 0.9 |
| results: frame and merge | 0.9 | 1.0 |
| import zstandard, lz4, orjson, tif1_native, others | 1.6 | 1.6 |
| open SQLite | 0.5 | 0.5 |
| results rows: read, decompress, decode | 0.5 | 0.3 |
| import pickle | 0.4 | 0.3 |
| schedule of the season | 0.4 | 0.3 |
| everything else | 1.0 | 0.9 |
| sum | 19.6 | 16.7 |

## What changed

All of it is start-up work that a polars laps and results read does not need.

- `core.py`: `tif1.models_shared` loads on first use. Most of its cost is the `CircuitInfo` dataclass.
  `tif1.core.CircuitInfo`, `LazyTelemetryDict` and the two private helpers still resolve, through the
  module `__getattr__`. A pandas session imports the module anyway.
- `cache.py`: `_pickle` instead of `pickle`. It is the same C code. The `pickle` module adds its
  pure-Python twin. Without the C module, `pickle` is used. New entry and test in `test_private_seams.py`.
- `events.py`: `_YearSchedule` (private) is a plain class with slots, not a dataclass.
- `models_polars.py`: three regular expressions compile on first use (`lazy_pattern`, as in `models.py`).
- `tests/unit/test_nemea_nf2.py`: new. `tools/perf/nemea_nf2_phases.py`: new, the tool of this report.

## Measurements

20 interleaved rounds, final tree. "A/A" is the control against a copy of itself. Negative is faster.

| step | control median | candidate median | pairs won | paired median | A/A |
| --- | --- | --- | --- | --- | --- |
| tif1's own part (`import` to `results`) | 18.60 | 15.98 | 19/20 | -2.81 ms | 13/20, -0.46 ms |
| `get_session`, polars imported before | 10.6 | 8.9 | | | 10.7 (copy) |
| `laps` | 3.9 | 3.3 | | | 3.7 (copy) |
| `results` | 3.7 | 3.4 | | | 3.5 (copy) |
| whole script, wall | 117.2 | 120.9 | 7/20 | +3.32 ms | 8/20, +3.16 ms |
| whole script, CPU | 116.4 | 117.9 | 8/20 | +1.89 ms | 8/20, +3.64 ms |

The wall cannot resolve 3 ms: the candidate moves as much as the copy of the control does. I claim no wall
gain. The load before the run was 1.03. The part tables of the control and of its copy agree (19.58 and
19.53 ms).

Parity: 0 of 131 polars and 0 of 133 pandas surfaces differ (final tree).

Tests (final tree): the unit files that touch the changed code, 3326 passed, 7 skipped, 4 failed, 2 errors.
All of the failures and errors come from the sandbox: `.github`, `tools/*.py` and the installed tif1 package
are not there. The same 4 tests (three in `test_corinth_c7_cli.py`, `test_the_canary_installs_every_seam_package`)
fail on the control too. `test_upstream_canary_report.py` could not be collected in my tree (missing files).
Ruff check, ruff format and ty are clean.

## Tried and dropped

- `lz4.frame` on first use, with laps rows read by the native decoder. Its import is 0.4 ms plus its bytecode. An earlier run
  with it gave 17/20 pairs and -2.86 ms, so it adds nothing measurable. It also broke
  `test_elis_e5_prefetch.py::test_interpreter_exit_never_waits_for_the_queued_reads`: a second thread got
  a half-imported `lz4.frame` (see the notes).
- The five regular expressions of `ergast/structure.py` on first use (outside my scope, measured in a
  copy). 19/20 pairs and -2.78 ms with them, -2.81 without. Do not apply.

## What is left and why

After the change the gap to the floor is about 10 ms (13 ms minus 2.8).

- Bytecode of 33 modules (tif1's, and a few of sqlite3, lz4 and zstandard), 6.0 ms. `core.py`, `models_polars.py`, `cache.py` and `helpers.py` are most
  of it. Only smaller modules would cut it: a split of `core.py`, not a small diff.
- Module bodies and finding the files, 3.9 ms. Classes, constants and function definitions. The largest
  single ones left are two `NamedTuple` classes in `models_polars.py` and the patterns above, 0.1-0.3 ms each.
- Season schedule 0.3, results frame and merge 1.0, everything else 0.9. Earlier rounds worked on them.
- sqlite3, the codecs, and reading and decoding the four rows are part of the floor, not of the gap.
- zstandard's `__init__` compiles a pattern to find the Python implementation (about 0.3 ms, laptop). To
  skip it, tif1 would load the private extension module. Not worth a private seam.

## Verdict

PARTIAL. Clear phase win: tif1's own part of the script is 2.8 ms (15%) faster in 19 of 20 pairs. The saving
is about 2.4% of the wall, so it misses both limits of rule 2 (3% or 5 ms) and counts only under the
phase-win clause of rule 3. No wall gain is proven. The changes are small, so I left them in the tree. If the
round keeps strictly to rule 2, drop them: nothing else depends on them.

## Changelog text

> A polars session no longer loads `tif1.models_shared` and the `pickle` module to read cached laps and
> results, and compiles three patterns only when it needs them (about 3 ms less start-up work per process).

Suggested sentence for `AGENTS.md`, private seams: "`cache.py` binds `pickle` to the C module `_pickle`
(Nemea NF2; `pickle` when it is missing): use only `loads`, `dumps` and `UnpicklingError` there."

## Notes for the integrator

- **Bug that was there before, not fixed:** `core_utils/lazy_import.import_promoted` returns
  `sys.modules[target]` without checking that its import is finished. If two threads read a `lazy_module` name
  for the first time together, one can get a half-imported module (`AttributeError`). This can hit `np`, `pd`
  and `_models` in `core.py`. A normal `import` statement waits. Suggested fix: return the module early only
  when `module.__spec__._initializing` is false. For this reason `_shared_models()` uses an import statement;
  a test reads `tif1.core.CircuitInfo` from eight threads.
- **Bug that was there before, not fixed:** a corrupt lz4 row in `laps_frames` or `laps_frames_pl` makes
  `Cache.get_laps_frame` raise `RuntimeError`. The docstring promises a miss. The `except` list lacks
  `RuntimeError` (reproduced on the control with a row cut in half).
- `cache.pickle` is now `_pickle`. It has no `HIGHEST_PROTOCOL` and no `DEFAULT_PROTOCOL`. The diffs of
  the other workers do not use them (checked 10:30 IST).
- Overlap: `core.py` (imports, `__getattr__`, `car_data`, `_empty_laps_frame`, one driver's laps) with NM7 and
  NM12; `cache.py` (import lines only) with NM4 and NM12; `models_polars.py` (three patterns) with NM5.
- `_YearSchedule` no longer has `==`, `repr` or `sessions=`/`resolutions=` arguments. Nothing uses them.
- Not run: the whole unit suite, the property suite, the perf gate, Python 3.11, 3.12, 3.14 and 3.15.

## Answers to REVIEW.md

- Sandbox, stop using the laptop, two queues, cancelled jobs: done. My laptop jobs were cancelled and sent to
  the sandbox. All final numbers are from there. I read the 09:46 note at 09:53, so one small laptop
  probe ran after it. It is not used here.
- "If the gap is under 3% or 5 ms, stop": it is below a plain `import polars`, but 13 ms above the fair floor,
  so I went on.
- Load average and early sending of the tree: read, no loops of mine wait for the load.
- Line for `tools/perf/README.md`: "`nemea_nf2_phases.py`: the warm polars `get_session` + `laps` + `results`
  script against its floor. `--src name=path` per tree; `--parts` splits tif1's own time into named parts."

# NM6. `tif1.utils`

## Hypothesis

- The import of `tif1.utils` loads pandas on a polars session.
- `delta_time` of two polars laps costs 14 ms per call, against about 1 ms on pandas.
- `to_datetime` costs 0.3-0.4 ms per string. `to_timedelta` costs 5-10 us.

## What changed

Only `src/tif1/utils.py`.

1. `pandas` and `numpy` are lazy. `recursive_dict_get` and `to_timedelta(timedelta)` never load them.
   The other helpers load pandas on their first call, because they return pandas objects.
2. `delta_time` converts a polars lap with `to_pandas(use_threads=False)`. By default pyarrow hands every
   column to its thread pool, and the threads wait for each other. The delta itself is computed as before.
3. `to_datetime` reads a plain `str` in a strict ISO form with `pd.Timestamp`. The pattern accepts
   `YYYY-MM-DD`, then optionally `T` or a space and `HH:MM[:SS[.1-9 digits]]`, then optionally `Z` or
   `+HH:MM`. Every other input, and every date that does not exist, still goes to `pd.to_datetime`.

New files: `tests/unit/test_nemea_nm6.py`, `tools/perf/nemea_nm6_utils.py` (A/B and answers of the
helpers, with a line in `tools/perf/README.md`).

## Measurements

Final A/B on the sandbox (4 cores), fresh processes, warm cache, offline, medians in ms. "A/A" is the control
against itself.

| flow | step | control | A/A | candidate | pairs won (A/A) |
| --- | --- | --- | --- | --- | --- |
| polars script that imports the module and uses `recursive_dict_get` | import | 161.0 | 194.3 | 0.4 | 8 of 8 (1) |
| | process | 336.5 | 366.9 | 148.7 | 8 of 8 (2) |
| 1,000 ISO strings | `to_datetime` | 136.5 | 137.3 | 1.0 | 8 of 8 (5) |
| | process | 361.8 | 361.8 | 229.0 | 8 of 8 (4) |
| | `to_timedelta`, 1,000 (not changed) | 2.79 | 2.77 | 2.76 | 7 of 8 (3) |
| polars `delta_time`, one call | import and first call | 169.2 | 174.2 | 172.8 | 7 of 16 (5) |
| | process | 338.9 | 348.4 | 343.2 | 5 of 16 (6) |
| polars `delta_time`, 21 calls | repeated call | 3.88 | 3.52 | 2.27 | 8 of 8 (4) |
| | process | 413.3 | 415.9 | 388.5 | 7 of 8 (5) |
| pandas `delta_time`, 21 calls | import and first call | 1.42 | 2.31 | 1.57 | 2 of 8 (1) |
| | repeated call | 0.38 | 0.36 | 0.33 | 5 of 8 (5) |
| | process | 291.5 | 288.5 | 288.1 | 4 of 8 (4) |

A script that compares two polars laps once gains nothing: pandas loads in the call instead of at the import.

The same A/B on the laptop (32 threads, other work running, 8 pairs):

| step | control | A/A | candidate | pairs won |
| --- | --- | --- | --- | --- |
| import | 315 | 333 | 0.35 | 8 of 8 |
| `to_datetime`, 1,000 | 396 | 370 | 1.8 | 8 of 8 |
| polars `delta_time`, repeated call | 13.0 | 12.4 | 6.1 | 8 of 8 |

The laptop's `delta_time` row was measured before one line was added (`import_promoted`), which acts on the first
call only. The thread pool costs more there, probably because pyarrow starts more threads (not checked).

Conversion of the two lap frames alone (laptop, two processes each, repeated calls, ms):

| conversion | first call | repeated calls |
| --- | --- | --- |
| `to_pandas()` (now) | 38, 41 | 5-37 |
| `to_pandas(use_threads=False)` | 20, 23 | 3-7 |
| own column-by-column build | 13, 31 | 2-5 |

### Rejected

- Own column-by-column build in `utils.py`: about 1 ms better than the one-word change, for 40 lines and a
  private copy of pyarrow's rules for strings and categories.
- Arithmetic on polars columns: the whole calculation on converted frames is 0.6-1.5 ms. The result must be a
  pandas Series, so pandas loads anyway.
- `to_timedelta`: `pd.Timedelta` directly takes 3.8 us, `pd.to_timedelta` 4.9 us. This saves 1 ms per 1,000
  strings, below the 5 ms limit.
- `datetime` objects in `to_datetime`: 30 us per call, and `pd.Timestamp` keeps `fold` where `to_datetime`
  drops it.

### Same answers

`nemea_nm6_utils.py answers` wrote 3,447 answers with the control and with this tree. The two files are
identical, byte for byte. They hold the class, unit, time zone type, value bits, dtypes, categories, index,
warnings and error text of:

- `to_datetime`: 3,000 random ISO-like strings (some invalid), about 70 fixed forms, 20 other objects, 5 list forms;
- `to_timedelta` and `recursive_dict_get`: 21 and 10 inputs;
- `delta_time`: fastest laps of 8 drivers and single laps of VER, race and qualifying, both backends; nulls in
  each column, NaN, empty and one-row frames, no `Distance`, no `Time`, other dtypes, chunks, a pandas lap
  against a polars lap, and pandas' string inference off.

`delphi_parity.py`: 0 of 131 polars and 0 of 133 pandas surfaces differ (sandbox).

Tests on the final code: `test_nemea_nm6.py`, `test_real_data_regressions.py`, `test_compatibility_coverage.py` and
`test_polars_without_pandas.py` (128 passed, sandbox), and `test_fastf1_surface_compliance.py` (laptop; one test
skipped in that run). `ruff check src tests`, the format of my files and `ty` are clean. `ruff check tools` reports one
finding in `tools/perf/nemea_survey.py:215`, which is not mine.

## Verdict

SHIP. The import and the ISO dates are clear wins, 8 of 8 pairs. A repeated `delta_time` on polars is 41% faster on
the sandbox and 53% on the laptop. One single `delta_time` call and the pandas backend do not change.

## Changelog text

- `import tif1.utils` no longer loads pandas and numpy. `to_datetime` reads ISO strings over 100 times faster,
  and a repeated `delta_time` of two polars laps takes about 40-50% less time. The results are unchanged.

## Notes for the integrator

- **Overlap with NM8.** NM8 gives `PolarsTelemetry.to_pandas` the same `use_threads=False` default. With NM8
  merged, the inner `if polars ...: / else:` of `_lap_car_data` can go back to `tel = tel.to_pandas()`, and the
  imports `import_promoted` and `loaded_module` can go. Nothing breaks if both stay.
- The survey's `utils` flow imports the module outside a timed step. With this change the pandas import moves
  into the first `delta_time` step, so that step looks slower there. Compare the whole process.
- `utils.py` has CRLF line endings. I kept them.
- `delta_time` on a polars session still loads pandas on its first call, because it returns a pandas Series and
  two pandas frames (documented). Returning polars objects would save that import, but it changes public types.
  This is the owner's decision. I did not do it.
- Existing bug, not changed: `delta_time(tel, lap)` with a **polars telemetry frame** instead of a lap returns
  an empty Series and an empty frame. The documentation says that a telemetry frame is accepted, and pandas
  frames work. `PolarsTelemetry` has no `get_car_data` or `telemetry`, so `_lap_car_data` finds nothing.
- Existing behaviour, not changed: on pandas the returned telemetry frames share data with the lap's memoized
  telemetry, as `get_car_data()` does.
- Review, optional points: (1) the table is now filled and the changelog text follows it. (2) See "Overlap with
  NM8". (3) `pd.Timestamp` against `pd.to_datetime` was compared on pandas 3.1.2 only. Not run on Pyodide's
  pandas 3.0. `test_nemea_nm6.py` has the comparison and would show a difference there.
- Not run: the whole unit suite, the property suite, the perf gate.

# Review of NM6 (24 December 2026)

Result: ready. Nothing must be fixed. Updated at 10:32 IST, after the report was completed. The source is the version
reviewed here.

## Must fix

None.

## Optional

1. `NM6.md`: the raw A/B numbers are not saved in the folder, so I could compare the tables only with each other.
2. `src/tif1/utils.py:49-56`: when NM8 is merged, `tel.to_pandas()` alone does the same (one thread, promoted import).
   The report says this already. The integrator can then drop the inner `if` and two imports.
3. Pyodide allows pandas 3.0, and the equality of `pd.Timestamp(text)` and `pd.to_datetime(text)` (unit included) was
   checked on pandas 3.1.2 only, by the author and by me. Worth one run there if a Pyodide job exists.

## Checked and fine

- `to_datetime`: 14,429 random ISO-like strings, 13,746 of them on the new route, against `pd.to_datetime`: type, value,
  unit, time zone class, `fold` and error text are equal. The strings cover the years 0000, 0001, 1677, 1678, 2262, 2263
  and 9999, impossible dates, hour 24, second 60, 1 to 10 digits of fraction and offsets up to 99:59.
- `delta_time`: 18 pairs of real qualifying laps on polars and on pandas, control against this tree: values, dtypes,
  index and class of all three results are equal.
- The import loads no pandas, numpy, polars or pyarrow.
- A lap frame from polars does not share memory with the lap's telemetry, also with one thread. On pandas the returned
  frames share data with the lap as before.
- A pandas import that is still running in another thread: `is_pandas_frame` handles the half-loaded module.
- The tests compare with pandas and block `pd.to_datetime` for the new route, so they fail without the change.
- `nemea_nm6_utils.py answers` writes values, types, warnings and errors of each input, so a difference would show.
- The report's claims follow from its tables: `to_datetime` 136.5 to 1.0 ms per 1,000 ("over 100 times"), repeated
  `delta_time` -41% and -53%, both with an A/A arm. It says openly that one single `delta_time` call gains nothing.
- Not run: the test suite, benchmarks, Pyodide, Windows, macOS.

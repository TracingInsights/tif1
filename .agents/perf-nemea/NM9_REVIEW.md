# Review of NM9 (24 December 2026, tree as of 10:02 IST)

Verdict: 1 point to fix. The rest is ready.

## Must fix

1. `src/tif1/models.py:847` (`Laps._rows` returns `self.iloc[run]`): an array taken from a selection can now write
   into `session.laps`. Copy-on-write does not protect the masked and category arrays: `to_numpy()` and `values`
   of an `Int64`, `boolean` or `category` column are writable views.
   Input (2025 Bahrain race, pandas):

   ```python
   ver = session.laps.pick_drivers("VER")          # also "1", pick_driver("1"); pick_team(s) when the rows are one run
   wind = ver["WindDirection"].to_numpy()          # Int64 without a missing value
   wind[0] = 0
   ```

   Result: the first VER row of `session.laps["WindDirection"]` is 0 too, and so is every later selection. In the
   control `session.laps` keeps its value. The same happens with `Deleted` (`boolean`), and with `.values` of
   `Compound`. With `.array` it happens for 35 columns. The control has this fault only for `pick_driver("VER")`
   (since Elis E7). This change extends it to `pick_drivers`, the selection that everybody uses.
   The report says "Writes do not cross (tested)". The test (`test_nemea_nm9.py:164`) writes through `.loc` only.
   Possible fix: give the slice its own memory (`self.iloc[run].copy()`), or copy only its extension columns.
   A copy of one run needs no index gather, so it should stay below the take. I did not measure it: do that
   first. A full copy also fixes `.array`, and a kept selection no longer keeps the whole table alive. Add a test
   that writes to `to_numpy()` and `values` of `WindDirection`, `Deleted` and `Compound`. If the integrator
   accepts the shared arrays because E7 has them, the report and the docstring must say so.

## Optional

- `src/tif1/models.py:901`: a table with two `DriverNumber` columns now raises `AttributeError: 'Laps' object has
  no attribute 'dtype'` for a car number. The control raises `ValueError`. Both fail, so nobody loses an answer.
  `nemea_nm9_compare.py` duplicates `Driver` only, so "exceptions are the same" is not true for this case.

## Checked and fine

- My own sweep against the control's `models.py`, 2,542 results: MultiIndex rows and columns, range indexes with
  another start or step, float, interval and category indexes, duplicated labels, object columns with arrays,
  tuples, bytes and mixed numbers, `string`/`str`/pyarrow categories, ordered and integer categories, `str`
  subclasses and enums, pyarrow durations and flags, `attrs`. Only the `DriverNumber` case above differs.
- Writes with `.loc`, `.iloc` and `*=`, in both directions, stay in their frame. A `Lap` holds its own values.
- `_row_interleaved_dtype`: `BooleanDtype` has no parameters, so its class is a safe key. An id is never -1.
- Nothing is remembered about the rows, so a changed table cannot give a stale answer.
- No threads and no cache code. A polars session does not import this module.
- The table in the report matches `NM9_flows_box.json`. The A/A run is shown, and the claim rests on the phase
  (8 of 8, about 4 times), not on the wall.

## Second look (10:55 IST)

**Ready in the integration tree, not in the author's tree.** `integ` now copies the run
(`self.iloc[run].copy()`), for `pick_driver` too. On the sandbox no write to `WindDirection` reaches `session.laps` any
more, and the 2,542 edge comparisons give the same result as before (only the optional `DriverNumber` case differs).
20 selections of the race: boolean take 3.4 ms, slice and copy 1.3, slice alone 0.55. So most of the gain stays. The
author's tree `NM9` still returns the shared slice (`models.py:847`): do not merge from it again. The timings in `NM9.md`
are from the version without the copy. The changelog says "about 4 times faster": measure that number once more.

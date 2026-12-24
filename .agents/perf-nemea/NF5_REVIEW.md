# Review of NF5 (24 December 2026, 10:29 IST)

**Ready.** No wrong value, dtype, index or class found.

## Must fix

Nothing.

## Optional

1. Three copies of one idea exist now: NF1 `_str_index` (`ergast_results.py`), NF5 `_str_index` / `_str_array`
   (`pandas_blocks.py`), NF3's optional `_decode_str`. Keep NF5's, as the report says. When NF1 imports it, note that
   NF1's version makes no `take`, while NF5's `_str_index` goes through `pc.take` with `np.arange`. Both give the same
   Index.
2. Changelog: "about 17 ms faster" on fragmented memory is measured on top of NM9 (22.5 -> 5.7 ms, 10 of 10).
   Without NM9 the laptop has no A/B of this change. Say it only if both ship.
3. `_probe_direct_blocks` builds the direct and the public frame with the same new `_str_index`. A wrong Index would
   be in both, so the probe cannot see it. The unit test covers it, as the report says. No change needed.
4. `NF5_load_tables.patch`: `_named_frame` gives an `object` Index for a dict without columns, where
   `pd.DataFrame({})` gives a `RangeIndex`. If the patch is taken, check that both builders always have a column, or
   return `pd.DataFrame(columns)` for an empty dict. I read this and did not run it.

## Checked and fine

- Sandbox, against `control_nohuge`, 2025 Bahrain race and qualifying: `get_telemetry()` of the fastest lap of VER,
  NOR and ALB, a column subset of it, `car_data["LEC"]`, the merged telemetry of SAI. Values, dtypes, block layout, class
  and column Index type are equal.
- Renaming columns or setting `columns.name` on one frame does not reach the next frame through the shared Index.
- The buffers: `take` copies, so nothing keeps a view of the codes. The offsets and bytes are held by the Arrow
  buffers. A lone surrogate falls back to pandas in `_str_index`; in a `DriverAhead` label it raises as before.
- `_arrow_strings_from_codes` and `_ARROW_STR_DTYPE` have no other user in `src`, `tests` or `tools`. A polars session
  does not reach the new code: `helpers._pb` is a lazy module there.
- No new private API and no new import: pandas has loaded `pyarrow.compute`.
- The claims match the tables. The report says itself that no wall gain is proven.
- Not checked: Windows, macOS, Pyodide, Python versions other than 3.13.

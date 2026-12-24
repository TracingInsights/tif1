# Review of NF1 (24 December 2026, 10:47 IST)

**Ready.** No wrong value, dtype, index or class found.

## Must fix

Nothing.

## Optional

1. NF5 adds the same idea as `pandas_blocks._str_index` and `_str_array`. Ship one copy. If NF1 imports NF5's, the
   child test must still pass: NF5's function calls `pc.take` on the system pool, so the default pool stays unused.
2. Docstring of `_str_index`: "5-30 ms", report "5 to 33 ms", changelog "5 to 35 ms". Use one range.
3. Verdict: the report says itself that a wall win exists only on fragmented memory (26 of 32 pairs, 5.7%) and that a
   count of sandbox walls alone is a REJECT by size. A script that calls `load()` first gains nothing (`load_only`,
   `quali_split`). The changelog text should name the script that gains: `laps` + `results` without `load()`.
4. `NF1_laptop_ab_pandas_others.json`: `load_only` on the laptop has a wall of 458.5 against 476.1 ms (3 of 8). The
   report gives only its `results` step (6.9 -> 7.1). It is probably noise, but add the line.

## Checked and fine

- Results frames of 5 cached sessions (Australia 2025 race, Bahrain 2025 qualifying and FP2, Monaco 1998, Monza
  2010) against the control: values, dtypes, block layout, index and column class, storage, Arrow type,
  names, `nbytes`. The same after adding a column, writing a cell, `loc`, a column subset, `sort_index`,
  `reset_index`, `rename`, `to_json`, `merge` and `index.str`.
- `_str_index` against `pd.Index` with the default options, `mode.string_storage="python"` and
  `future.infer_string=False`, on Python 3.13 and 3.15: same class, dtype, storage and values for ASCII, non-ASCII,
  empty text, an empty list and `number/code` labels. A lone surrogate raises the same `UnicodeEncodeError`.
- The buffers are read only for pandas and are held by the Arrow array: the offsets array and the bytes have no other user.
- Setting `columns.name` on one frame does not reach the next one: each frame builds its own Index.
- A polars session does not reach the code. No private API, no process-wide setting.
- The last edit of `_str_index` (an `Any` name for the array class) was read after my probes; it does not change the call.
- The table agrees with the JSON files. The A/A arms are given.
- Not checked: Windows, macOS, Pyodide. My probes ran on the laptop at about 09:48, before I had read that
  laptop runs were stopped; they were value checks, not timings.

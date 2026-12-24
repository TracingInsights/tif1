# Review of NM7, second pass (24 December 2026, 09:53 IST)

This replaces the first pass. Result: ready. Nothing must be fixed in the code. The report was completed
at 09:54 IST (615 tests passed, lint and types clean, by the author's account). The source is the one reviewed here, and both
optional points below are now in the report.

## Must fix

None. The must-fix point of the first pass (changelog) is done, and so are its optional points 1 and 2.

## Optional

1. `Mapping.register(PolarsEvent)` makes a `Mapping` that iterates over values. The comment in the source says so.
   Foreign code that tests `isinstance(x, Mapping)` and runs `{k: x[k] for k in x}` raises `KeyError`. `dict(x)`,
   `{**x}` and pandas are right because they use `keys()`. I found no such code in tif1 that gets an event.
2. `np.asarray(event)` and `np.array([event])` raise too. The table has the first, the changelog has neither. (Fixed at 09:54 IST.)

## Checked and fine

- 635 events again on the revised class (2018-2026 on the default schedule and on Ergast, eight older seasons): labels,
  order, values, types, `get_session_date` and its errors are equal to the pandas event.
- `pd.Series(event)`, `pd.DataFrame([event])` and `pd.DataFrame([a, b])` keep labels and dtypes.
- Pickle protocols 0 to 5 work. The `__getstate__` form also works on 3.11, 3.12, 3.14 and 3.15.
- About 40 uses compared with the pandas event. Each difference is in the table or raises, apart from
  `Timedelta` becoming `timedelta` when two dates are subtracted, which follows from the date type.
- No pandas, numpy or pyarrow import, also after `values()` and `==`.
- `core.py` did not change since the first pass.
- `nemea_nm7_parity.py sweep` compares both classes field by field, with errors, and counts every difference.
- Not run: the test suite, benchmarks, Windows, macOS, Pyodide.

---

The first pass, for the record:

# Review of NM7 (24 December 2026)

Result of the first pass, replaced by the second pass (ready): 1 point of the report had to be fixed. It is fixed.

## Must fix

1. `.agents/perf-nemea/NM7.md`, section "Changelog text". The owner's decision (`DECISIONS.md`) says that the
   changelog must list every use that behaves differently. The text leaves out uses that your own table has,
   and two of them give a wrong answer without an error:
   - `pd.Series(session.event)` and `pd.DataFrame([session.event])` lose the labels. Input: 2025 Monaco, polars.
     Columns are `0, 1, 2, ...` instead of `RoundNumber, Country, Location, ...`, so
     `pd.DataFrame([event])["EventName"]` raises `KeyError`.
   - `if event:` is `True` instead of `ValueError`.
   - Also missing: `isinstance(event, tif1.events.Event)` and `pd.Series` are `False`, a list of labels gives a
     `dict`, a slice of labels raises, and the Series methods (`.loc`, `.values`, `.isna()`, ...) raise.
   One or two more sentences are enough.

Not a fault of the change: lines 51, 67 and 68 of the report still held `@@PANDAS@@`, `@@TESTS@@` and
`@@LINT@@` at 09:35 IST. Until they are filled, the report gives no result for the pandas timings, the tests and
the lint, so I did not check those claims.

## Optional

1. `src/tif1/event_polars.py:60`: `pickle.dumps(event, 0)` and `pickle.dumps(event, 1)` raise
   `TypeError: a class that defines __slots__ without defining __getstate__ cannot be pickled`. The pandas
   `Event` works with both. Protocol 2 and later work, and so do `copy.copy` and `copy.deepcopy`. Either
   drop `__slots__`, or add `__reduce__`, or put it in the table ("pickle" row).
2. `pd.isna(event)` gives `False` for the whole event instead of one bool per label. It is a third silent
   change and is not in the table.
3. `test_values_match_the_pandas_event` replaces `NaT` by `None` and ignores spaces. The exact text is
   compared for Monaco only. That is enough, because the sweep covers the rest.

## Checked and fine

- 635 events (2018-2026 on the default schedule and on Ergast, and eight older seasons): labels, order, values,
  types and UTC offsets are equal, with `Timestamp` as `datetime` and `NaT` as `None`. The printed text differs
  only where `NaT` becomes `None` (2020 Emilia Romagna).
- `get_session_date` for 15 identifiers, local and UTC, gives the same values and the same errors on all of them.
- No event of these seasons has a missing `EventDate`, so `sess.event["EventDate"].year` in
  `charts/performance.py:491` is safe.
- `Session.date` and the scheduled start keep the pandas event. Pandas sessions run the old code.
- No pandas, numpy or pyarrow import. The module uses the standard library only, so 3.11 to 3.15, Windows,
  macOS and Pyodide need nothing special. No threads, no memo, no cache.
- Reads of `session.event` inside `src/tif1` and `docs/` use only forms that work on both classes.
- The timing claims match the JSON file. The floor flow is reported.
- Not run: the test suite, benchmarks, 3.15.

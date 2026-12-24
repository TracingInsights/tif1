# Review of NF2 (24 December 2026, 10:33 IST)

**Ready.** I read the change and ran nothing for it. No wrong value, class or exception found.

## Must fix

Nothing.

## Optional

1. For the integrator's decision: rule 3 asks for a phase win "with the wall no worse". The wall is +3.3 ms (7 of 20
   pairs) and the identical copy of the control is +3.2 ms (8 of 20). So the wall is neither better nor worse, it is not
   resolved. The report says this. "PARTIAL" and "drop them if the round keeps strictly to rule 2" are fair.
2. `cache.py`: the name `pickle` for the C module can mislead a later editor: `pickle.HIGHEST_PROTOCOL` and
   `pickle.DEFAULT_PROTOCOL` do not exist there. The report proposes a line for
   `AGENTS.md`. Put the same half line in the comment above the import: "only `loads`, `dumps`, `UnpicklingError`".
3. `test_polars_model_patterns_compile_on_first_use`: the last pattern check passes also with a plain `re.compile`,
   because the test never asserts that the name is a `LazyPattern` before the first use (another test may have used
   it). A child process, as in the first test, can assert that. It guards 0.1-0.3 ms, so it may stay as it is.
4. The two old bugs in the notes are worth a ticket: the half-imported module from `import_promoted` with two
   threads, and `Cache.get_laps_frame` raising `RuntimeError` on a corrupt lz4 row where the docstring promises a miss.

## Checked and fine

- Every use of the four names that `core.py` no longer imports: `core.py` itself goes through `_shared_models()` or uses
  them in annotations only (`from __future__ import annotations`); `tests` and `tif1.__init__` reach them through
  `core.__getattr__` or `tif1.models_shared`. No test patches them on `tif1.core`.
- `_shared_models()` is an import statement, so a second thread waits for the import lock. `models_shared` imports
  `tif1.models` only for type checkers, so there is no new cycle.
- `cache.py` uses only `loads`, `dumps(protocol=5)` and `UnpicklingError`. They are the same objects that the
  `pickle` module exports, so rows stay byte for byte the same and the `except` lists still match. The fallback import
  covers an interpreter without the C module.
- `_YearSchedule`: the three places that build it pass `payload`, `events`, `expires_at` by position and `generation`
  by name. Nothing compares or prints a record. Each record gets its own two dicts.
- The three patterns are used only as `NAME.match(...)`, which `LazyPattern` forwards. Two threads may compile one twice, with
  the same result.
- The parts tables add up (19.6 and 16.7 ms). By reading: the fresh-process test and the seam test fail on
  the control; the `_pickle` equality test and the memo test pass there too.
- Not checked: Python 3.11, 3.12, 3.14 and 3.15, Windows, macOS, Pyodide.

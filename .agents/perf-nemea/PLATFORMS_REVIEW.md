# Platforms: what can fail where the change was not run

Read-only review of the uncommitted change in `~/.cache/tif1-perf/nemea/integ`, 24 December 2026.
No test ran on any of these platforms. The findings come from reading the code, `uv.lock` and the
standard library sources of Python 3.11 to 3.15.

**Result: no certain CI failure and no certain failure for users.** One test can fail on a slow runner
(1). Two entries are missing from the seam table (2). One test file does not run on 3.15 (3).

## Problems

### 1. A 0.3 s window in a new test

- File: `tests/unit/test_nemea_nf2.py:126`, `:132-137`
- Platform: a slow runner. Windows (3.11, 3.14; these jobs do not block) is the most likely one, then Linux with `-n auto`.
- Why: the module under import sleeps 0.3 s. The main thread must call `lazy_module` inside that time. If it
  gets the processor later, the import is done, `lazy_module` returns the real module, and
  `assert isinstance(namespace["slow"], LazyModule)` fails. The code is correct then, only the test fails.
  `tests/conftest.py:21-25` records Windows runners that took 2.7 s and 14 s in correctness tests.
- Fix: let the test end the import, not a clock. Put an `Event` where the module can read it (for example
  `sys._nf2_gate`), write `sys._nf2_gate.wait(10)` in the module in place of `time.sleep(0.3)`, and call
  `gate.set()` after the `isinstance` assert and before `.LAST`. Delete the attribute at the end.

### 2. Private APIs missing from `tests/unit/test_private_seams.py`

- `src/tif1/core_utils/lazy_import.py:59` reads `module.__spec__._initializing` (CPython, new in this change).
  Python 3.11 to 3.15.0rc1 all set it (`importlib/_bootstrap.py`), so nothing fails today. If a later Python
  drops it, `getattr(..., False)` gives half loaded modules again. Only the test of point 1 would show it.
- `src/tif1/models.py:1363` reads `IntegerArray._data` and `._mask` (pandas). The table names only
  `IntegerArray._simple_new`. `frame_codec.py:178-179` and `:398` used both before this change.
- Fix: one `Seam` for `python` (`ModuleSpec._initializing`, fallback: a half loaded module) with a small test,
  and `_data`/`_mask` added to the surface of a pandas entry.

### 3. `test_nemea_nm1.py` is skipped as a whole on Python 3.15

- File: `tests/unit/test_nemea_nm1.py:21` (`importorskip("lz4.frame")` for the module)
- Platform: Python 3.15, in the `test` and `native` jobs (`pyproject.toml` installs no lz4 there).
- Why: no failure, but a gap. 3.15 is the only version in CI that stores the rows with zstd, and
  `test_a_cut_row_in_the_tier_is_a_cache_miss` (`:81`) does not need lz4 itself.
- Fix: move `test_a_cut_row_in_the_tier_is_a_cache_miss` to a file without that skip. Leave the rest as it is.
  The skip must stay for `test_no_row_buffer_is_advised_for_huge_pages` (`:137`), whose child process
  compresses with lz4, and for `test_decoded_frames_keep_views_of_the_row_buffer` (`:157`): a zstd row is
  read-only `bytes`, `_writable_body` (`frame_codec.py:964`) copies it, and the shared memory assert would fail.

## Possible, not proven

- `tests/unit/test_nemea_nf3.py:56-58`: `pool.bytes_allocated() == held`. A garbage collection inside the
  measured call can free Arrow memory of earlier tests in the same worker, and the number drops. When it
  runs depends on the Python version and on the test files before it. Fix: `gc.collect()` and
  `gc.disable()` around the measurement.
- `tests/unit/test_nemea_fl1.py:226-234`: the fork runs inside the pytest worker, which has other threads, and
  `os.waitpid(pid, 0)` has no time limit. A child that hangs holds the job for its 25 minutes. I found no
  lock that would do this. Fix: a child interpreter with `timeout=`, as `test_nemea_nm12.py:383` does.

- `tests/unit/test_nemea_nm10.py`, `test_a_loop_over_the_drivers_fetches_each_file_once` and
  `test_the_same_lap_of_every_driver`: a slot waits at most `WAIT_LIMIT = 3.0` s (`src/tif1/first_wave.py:70`). If a
  lookahead thread gets no processor for that long, the lap is requested again and the exact request count is wrong.
  Ten times the margin of problem 1. Fix: `monkeypatch.setattr(first_wave, "WAIT_LIMIT", 60.0)` in the `client` fixture.
- Linux with `fork` (the default up to Python 3.13) and macOS with an explicit `fork`: two module locks are not
  renewed in the child, `src/tif1/ergast/jolpica.py:203` (`_limiter_lock`) and
  `src/tif1/core_utils/telemetry_stream.py:35` (`_exit_hook_lock`). Both are older than this change and held for a
  very short time. Fix: one `renew_locks_after_fork(globals(), "...")` line below each.

## Checked, no problem found

- Syntax: all 104 changed or new Python files parse with Python 3.11. I found no standard library call newer than 3.11
  (`object.__getstate__` in `event_polars.py` is 3.11; `.locked()` in `test_nemea_nm12.py:437` is on a plain `Lock`).
- Lint: `ruff check` and `ruff format --check` pass on the 104 files (ruff 0.16.6; the hook pins 0.16.2).
  New JSON files parse, no file is over 400 KB, only `.patch` files have trailing spaces (the hook excludes them).
- Fork: every `os.register_at_fork` is behind `hasattr`. Both tests that call `os.fork` skip without it. The
  hook tests in `TestForkHooks` call plain functions and need no fork.
- Windows: `/proc` test skips. No new test deletes a folder with an open cache in it: pytest keeps the
  temporary folders. Text output of child processes is ASCII or read as UTF-8.
- Start methods: the pickling tests use a new interpreter and no `multiprocessing`, so the default of 3.14 does not matter.
- Processor count: `test_nemea_nf4.py` and `test_nemea_fl2.py` replace `os.cpu_count`, which is what
  `_decompress_workers` reads.
- `tif1-native`: the new tests do not need it. The tests of the extension skip without it.
- Shared state: `test_nemea_nm3.py` and `test_nemea_nm4.py` leave a table in the process-wide laps cache, as older
  files do. The unit test files that build the same session set its laps themselves or clear the cache first.
- Pyodide (Python 3.14, pandas 3.0.2, pyarrow 22): no new thread, fork or pool starts without a check, and the calls
  that build the string arrays are public ones. The private `_data`/`_mask` read is in problem 2.

## Not checked

The jobs themselves, macOS, free-threaded builds, the perf gate and the network parts of the Pyodide check.

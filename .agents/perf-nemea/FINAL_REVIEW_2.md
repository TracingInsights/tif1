# Second look: the fixes of the 6 findings in FINAL.md

24 December 2026, 12:40 IST. Tree: `nemea/integ`, uncommitted diff. By reading only: no test, script or
benchmark was run, so nothing below was reproduced. Read in the source: the fork code and its callers, and the fork
hooks of `concurrent.futures.thread` in the installed Python 3.11 to 3.15 (the lock hooks are the same in all five).

**Verdict: ready.** Findings 1 to 4 and 6 are solved. Finding 5 is solved for `get_cache()`, with one part left that
HEAD has too (A). I found no new deadlock, lost write, wrong value, import cycle, or Windows / Pyodide import error.
The fix of finding 4 turns the NM5 speed-up off after `load_async()` (C): same values, HEAD's speed. Nothing below
blocks. The changelog line about forks is not exact while A is open: change one of the two.

## The findings

| # | Solved | Why |
| --- | --- | --- |
| 1 deadlock with `concurrent.futures` | yes | `_commit_before_fork` waits at most 0.5 s and then forks without the lock. The reader then gets the shutdown lock and goes on. In the other hook order, `_sqlite_lock` is asked for first and with the same limit, so there is no circle. The submits are still inside the lock (`cache.py:3448`, `3867`): such a fork costs 0.5 s, and see B. |
| 2 two forks at once | yes | `_fork_hold` is per thread, and the shared list and its `clear()` are gone. Each thread releases only what it took, in the parent and in the child. A fork without the "before" hook (a C caller) finds `None`. |
| 3 worker that returns a session | yes | The child gets new `_FRAME_MATERIALIZATION_LOCK`, `_LAZY_STREAM_WRITES_LOCK`, `_cache_lock` and `_frame_writers_lock`, and an empty `_frame_writers`. `flush()` in the child has no writer of the parent to join. Its own writer uses the child's cache. |
| 4 edited clock on polars | yes | `_holds_lone_lap` uses the payload only when the loaded clock equals the clock that the payload path will use. A null, a missing lap, a dropped column or no entry in the lap cache gives False, and the stored row answers. The lap cache entry is a separate frame: `base_class_view` and `_adopt` both clone, so `replace_column` on `session.laps` does not reach it. The branch uses no numpy and no query plan. `load()` fills the lap cache through the `laps` property; `load_async()` does not, see C. |
| 5 child on the parent's connection | yes for `get_cache()` | The hook moves the cache to `_forked_parent`, and the first access (or `adopt_cache`) opens the same directory and commits each write. A nested fork, `hand_over_cache` before the first access, and `enable_cache(path)` in the child are correct. The parent's connection is not closed by `enable_cache` in the child any more. Left: A. |
| 6 other locks | yes | All the locks that the finding names are renewed, and `_bundles` is cleared. All are plain `Lock` objects that are read as module globals at each use, with no alias or default argument, so the new object is seen. Locks that it does not name: see D. |

Imports: `core_utils/runtime.py` imports only the standard library, `gc_control` and `exceptions`, so the new imports in
`ocsp_cache`, `session_lookahead`, `events` and `payload_loader` make no cycle. Each registration checks for
`os.register_at_fork`.

## Left over (not blocking)

### A. Medium. Rows that an inherited pandas session has not read still use the parent's cache object (in HEAD too)

- Where: `LazyDriverFrameSource._cache` (`_load`, `fetch`, `hydrate_lazy_sources`, `_lone_lap_frame`) and
  `_PrefetchedRow.take` in `cache.py`.
- Sequence: pandas, warm `load()`, then `Process(target=work, args=(session,))` with `fork`. `work` reads the telemetry
  of a driver. The source reads through the parent's cache object, on its connection or its idle readers. These are
  only reads.
- It can hang in two cases. (1) `_sqlite_lock` was held at the fork and the hook gave up after 0.5 s.
  (2) `_reader_slots` (`cache.py:582`): each worker holds a permit while it reads a row, and no hook looks at it. When
  the workers hold all permits at the fork, the child waits for ever. There are 4 permits, or fewer with fewer CPUs.
  Another thread's pooled read can take all of them. The read-ahead has 2 lanes, so with 2 CPUs a script with one
  thread is enough: read two drivers, then fork while the other rows are read ahead.
- HEAD: the same, and in HEAD a held `_sqlite_lock` hangs the child each time.
- Smallest fix: in the source and in `take()`, use `get_cache()` when the `_connection_pid` of the held cache is another
  process. Until then "A forked process now opens its own connections, threads and cache" (`CHANGELOG.md:540`) is not
  true for these reads.

### B. Low. A fork that gives up after 0.5 s can leave slow writes in the child (in HEAD too)

- Sequence: a thread of the parent is inside one long write of frame rows (`set_telemetry_frames_batch`, slow disk), or
  is the reader of finding 1 while earlier writes wait for their commit. The fork goes on without the commit.
- Result: the child's memory holds an open write transaction. SQLite then refuses the child's own writes after
  `sqlite_timeout` (30 s) each. Reads work. The rows are not stored, and nothing hangs for ever.
- A comment in the code measures such a write at about 0.2 s, so 0.5 s covers the usual case.
- Fix, later: move the two submits out of `with self._sqlite_lock`. Then the limit can be longer without a deadlock.

### C. Low, speed only. A lone polars lap after `load_async()` reads the whole row (new with the fix of 4)

- Sequence: cached race, `lib="polars"`, `await session.load_async()`, then a loop over the fastest lap of each driver.
- Cause: `load_async()` calls `laps_async()`, which sets `_laps` but not the process' lap cache. The only writer of
  that cache is the `laps` property (`core.py:5969`). `_loaded_lap_clock` then returns `None`, and `_holds_lone_lap`
  gives the lap to the driver's row.
- Result: right values, but the rows of all drivers are read, as in HEAD. The docstring of `_holds_lone_lap` gives
  ~110 ms for that and ~2.5 ms for one payload; I did not measure it. The pandas path has the same condition
  (`cache.py:1849`). An unpickled session in a new process, and an entry that the lap cache dropped, take the row too.
- The tests do not show it, because their fixture fills the lap cache by hand.
- Smallest fix: store the unbound laps in `laps_async()` too.

### D. Low. Process-wide locks that no hook renews (in HEAD too)

The two lap caches (`_global_lap_cache*`), `ergast.payloads._memo`, `jolpica._limiter_lock` and the limiter's `_lock`
(not held while it sleeps), `cdn` `_latency_lock`, the circuit breaker in `retry.py`, `telemetry_stream._exit_hook_lock`.
The same kind as finding 6, held for very short times.

## Tests

- `test_a_forked_child_shares_no_pool_connection_or_lock` does a real fork with the named locks held, on both ways to
  the cache. It covers 3, 5 and 6 (the locks, not a real frame writer, and not `_bundles`).
- `TestForkHooks` calls the hooks without a fork: it covers the logic of 1 and 2, not the real circle with
  `concurrent.futures`. It has no dependency on `fork`, so it can run on Windows.
- `test_an_edited_clock_leaves_the_lap_to_the_stored_row` covers 4. Its fixture puts the clone in the lap cache by hand,
  so no test there checks that the real path (`_unbound_laps`) stores a separate frame. I checked that by reading.
- No test covers A or C.

## Not checked

The other parts of the diff, the known limit of SQLite and forks in FINAL.md, and all timings.

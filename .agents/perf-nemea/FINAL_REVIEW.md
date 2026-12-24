# Final review of the parts without a second reader

24 December 2026. Tree: `nemea/integ`, uncommitted diff against 702b260. By reading only: no test, script or
benchmark was run, so no finding below was reproduced. The order of the fork hooks was checked in the source of the
system's Python 3.14 (`concurrent/futures/thread.py`, `logging`, `multiprocessing/popen_fork.py`).

**Verdict: not ready.** The fork code of `cache.py` can stop a process for ever in two ways that HEAD does not have
(1, 2), and it does not cover one lock that hangs a worker that sends back a session (3). The fixes are small. The
values, the memory sharing and the memo code are correct, except finding 4. Finding 5 is as old as HEAD, but the
changelog says that it is solved.

## Findings

### 1. High. A fork beside a cached load can deadlock (new, not in HEAD)

- Where: `cache.py:4467` (`_commit_before_fork`), with `cache.py:3441-3453` (`stream_telemetry_frame_rows`) and
  `cache.py:3866-3869` (polars rows when pyarrow is imported).
- Cause: two locks taken in opposite order. `concurrent.futures.thread` also has a "before fork" hook, which takes its
  `_global_shutdown_lock`. Hooks run in reverse order of registration. tif1 imports `ThreadPoolExecutor` lazily, after
  `tif1.cache`, so that hook runs first, and `_commit_before_fork` then waits for `_sqlite_lock`. The two readers call
  `pool.submit()` while they hold `_sqlite_lock`, and `submit()` needs `_global_shutdown_lock`.
- Sequence: `import tif1`; one warm load (it imports `concurrent.futures.thread`). Thread B reads the rows of a cached
  race (pandas, `fetch_all_laps_telemetry()` or a lap loop) and is inside its ~20 submits. Thread A starts a
  `multiprocessing` process with `fork` (the default on Linux up to Python 3.13), or calls `os.fork()`.
- Result: A holds the shutdown lock and waits for `_sqlite_lock`. B holds `_sqlite_lock` and waits for the shutdown
  lock. Both wait for ever. The window is the time of the submits (a few ms, estimate).
- The same blocking `acquire()` has two smaller effects: a signal handler that forks while the main thread is inside a
  cache call hangs, and a fork waits up to `sqlite_timeout` (30 s) while another thread waits for the write lock of
  another process.
- HEAD: no. It has no lock in a fork hook.
- Smallest fix: `if not cache._sqlite_lock.acquire(timeout=1): return`. Without the lock the fork goes on as in HEAD.
  Better in addition: move `_submit_frame_row_reads(...)` out of the `with self._sqlite_lock` block (it needs only
  `stored`).

### 2. High. Two threads that fork at the same time leave the cache locked for ever (new, not in HEAD)

- Where: `cache.py:4465` (`_fork_locked.clear()`) and `cache.py:4475-4480`.
- Cause: `_fork_locked` is one list for all threads. Python runs the hooks without a common lock, and the GIL can
  change hands between A's `append` and its fork (the commit releases it).
- Sequence: a cache is open and has a pending write. Thread A forks: it takes `_sqlite_lock`, appends the cache and
  commits. Thread B forks: it runs `_fork_locked.clear()` and waits for `_sqlite_lock`. A forks, and its "after" hook
  finds an empty list.
- Result: `_sqlite_lock` is never released in the parent or in A's child. B never returns from `os.fork()`, and the
  next cache read or write in the parent hangs.
- Condition: `concurrent.futures.thread` is not imported, or was imported before `tif1.cache` (for example
  `from concurrent.futures import ThreadPoolExecutor` above `import tif1`). In the other order its lock keeps the two
  forks apart, and finding 1 applies. So each import order has one of the two faults.
- HEAD: no.
- Smallest fix: keep the held cache per thread (`threading.local()`), and remove the `clear()`. The "after in parent"
  hook also runs when `os.fork` fails, so nothing is left over.

### 3. High. A worker forked while the frames are written hangs when it returns a session

- Where: `core.py:722` and `core.py:8393` (`_FRAME_MATERIALIZATION_LOCK`), `cache.py:4417-4419` (`hand_over_cache`
  -> `flush` -> `_join_frame_writers`).
- Cause: the background writer holds `_FRAME_MATERIALIZATION_LOCK` for the whole write of the frame rows (~0.4-0.5 s
  after a cold load, says the comment at `core.py:8377`). No fork hook renews that lock.
- Sequence (Linux, `fork`): the parent loads race 1 cold with `telemetry="eager"` and at once starts a
  `ProcessPoolExecutor` with `pool.submit(work, session)`. `work` receives the pickled session, so `adopt_cache` opens
  the child's own cache. It then loads race 2, whose frames are not in the tier, and returns a `Session`.
- The parent's own `flush()` (when it pickles `session`) does not help. With `fork`, `ProcessPoolExecutor.submit` starts
  its workers before its feeder thread pickles the arguments, and `Pool` forks when it is made. So the fork comes first,
  while the writer still runs.
- Result: the child's writer thread waits for ever for the inherited lock. Pickling the result calls `flush()`, which
  joins that thread. The worker never answers, and the parent waits for ever. `close()` and `clear()` in that child
  hang too. A worker that returns no session does not hang, but its frame rows are never written.
- HEAD: the lock without a hook is there, so a child of `os.fork()` that ends with `sys.exit()` hangs in
  `_cleanup_cache`, and frame rows are lost. The hang on the way back is new: a session could not be pickled in HEAD.
- Smallest fix: an "after in child" hook in `core.py` that makes `_FRAME_MATERIALIZATION_LOCK` and
  `_LAZY_STREAM_WRITES_LOCK` new, and one in `cache.py` that makes `_cache_lock` and `_frame_writers_lock` new and
  clears `_frame_writers`. `adopt_cache` needs `_cache_lock`.

### 4. Medium. Polars: a lone lap after `load()` takes the clock of an edited `session.laps` (new)

- Where: `models_polars.py:3480` and `3488` (`_holds_lone_lap`) -> `core.py:7962-7972`
  (`_cached_payload_telemetry_df`), which reads the clock with `_lap_clock`, that is from `session.laps` as it is now.
- Sequence: cached race, `lib="polars"`, `session.load()`. The script changes the table in place before it reads
  telemetry, for example
  `laps = session.laps; laps.replace_column(laps.get_column_index("LapStartTime"), laps["LapStartTime"] + timedelta(seconds=10))`.
  Then `laps.pick_drivers("VER").pick_fastest().telemetry`.
- Result: `SessionTime` of that lap is 10 s late (`Date` too, after an edit of `LapStartDate`). The next lap of the same
  driver comes from the stored row and has the right clock.
- HEAD: no after `load()`: it read the stored row. Without `load()`, HEAD builds a lone lap in the same way.
- The pandas twin has the guard (`_loaded_lap_clock`), and the polars code guards only against a removed column.
- Smallest fix: give `_loaded_lap_clock` a polars branch (the process' lap cache holds an unedited clone of the
  columns) and use it for this lap. Without a loaded clock, return False so that the row answers.

### 5. Medium. A forked child that unpickles no session still uses the parent's cache connection (in HEAD too)

- Where: `cache.py:4391-4400` (`get_cache` has no check of the process) and `cache.py:2411-2442` (`_commit_if_needed`).
  Only `Session.__setstate__` (`core.py:1495`) calls `adopt_cache`.
- Sequence (Linux, `fork`): the parent has read a session. Then `multiprocessing.Process(target=work, args=(session,))`,
  whose arguments are inherited and not pickled, or a `Pool` worker that calls `tif1.get_session(...)` itself.
- Result: the child reads and writes on the parent's SQLite connection, which SQLite forbids. In a child of another
  process than the opener, `_commit_if_needed` starts no delayed commit. So the child's first cache write holds the
  write lock until 100 writes or `close()`; other processes wait up to `sqlite_timeout` (30 s) for each write. A pool
  that ends its workers loses these rows.
- HEAD: the same. But `CHANGELOG.md:536-540` says "A forked process now opens its own connections, threads and cache".
  That is true for the network code, and for the cache only after a pickled session arrived.
- Smallest fix: in `get_cache()`, when `_cache._connection_pid` is the pid of another process, do the swap of
  `adopt_cache` (keep the old one in `_inherited_caches`, open the same directory, commit each write). Rows that an
  inherited session holds unread (`LazyDriverFrameSource._cache`) keep the old cache. Or correct the changelog.

### 6. Low. Other locks and one table of downloads that a child inherits as they are (in HEAD too)

- `http_session._metrics_lock` (`http_session.py:84`): held for microseconds by each fetch thread. If the fork falls
  there, the child's first `get_session()` of `http_session` waits for ever.
- `ocsp_cache._lock` (`ocsp_cache.py:62`): held during a write. The child then hangs in `close_session` at exit.
- `session_bundle._bundles` (`session_bundle.py:64`), only with `session_bundle=True` (off by default): a download that
  runs at the fork never ends in the child, and `member()` waits for it without a limit.
- `events._year_schedules_lock`, `payload_loader._url_loader_lock`, `session_lookahead._lock`,
  `cache._DECOMPRESS_POOL_LOCK`: the same, for very short times.
- Smallest fix: renew `_metrics_lock` in the hook that is there, and add hooks for `ocsp_cache` and `session_bundle`
  (`_bundles.clear()`).

## Known limit, not a finding

A child opens its own connection while the parent's one is still in its memory. SQLite keeps its POSIX lock state per
process, so the child may believe that it holds locks that only the parent has. If the parent closes the cache or ends
while the child goes on writing, another process can remove the WAL file under the child. This is from SQLite's general
rule about forks, and I did not test it. HEAD has it too.

Other cases from the brief:

- Two caches: `_commit_before_fork` handles only the process' cache (`_cache`). A second `Cache(path)` object with a
  pending write is not committed or held at the fork. A child that opens the same file then waits for a write lock that
  nobody releases. HEAD has it too. It needs a cache object made by hand.
- macOS: the default start is `spawn`, so the hooks matter only for an explicit `fork`; the code is the same.
- Windows and Pyodide: the hooks are registered only when `os.register_at_fork` exists.

## Parts found correct

- `first_wave`, `http_session`, `async_fetch` hooks: slots, connections, pools and their own locks are renewed; the
  parent's niquests session is kept, not closed.
- `adopt_cache`, `hand_over_cache`, `_commit_interval`: a process with an open cache keeps it, a forked child that
  unpickles a session opens its own (finding 5 for the others), a nested fork does the same again, and each write
  commits. A failed `os.fork` releases the lock (one thread).
- `_write_polars_ipc`: the clone shares the data and not the lock of the frame object.
- `Cache.__del__`: the return with `os is None` leaves nothing uncommitted for the process' cache.
- `_lone_lap_frame`: copied arrays, the loaded clock, incomplete payloads and missing clocks go to the row.
- `PolarsRowSource`, `get_polars_rows`, `untouched_source`, `row_walk`, `held_rows`: spans are checked against the
  frame, a row with a handed-out lap is not used whole, uncommitted rows are read on the main connection. Two threads
  that ask for the same lap can build it twice, with equal values.
- `_loaded_lap_clock`, `_lazy_lone_before`, `_polars_driver_row`, `_polars_rows_to_read`, the `list(...)` copies: correct.
- `_join_stored_laps`, `_joined_telemetry`, `LazyTelemetryDict`: same rows, order and `Time` as the general path; the
  in-place `vstack` changes only a new frame, not the held row.
- `frame_codec` (`codes_only`, `objcodes`, `strcodes`, `_joined_str_codes`): missing values, constants, mixed layouts and
  corrupt codes give what HEAD gives; the moved buffers belong to a decode that nothing else reads.
- `models._telemetry_refs`, `Laps.telemetry`: same references and the same count of drivers, a missing driver included.
- `_typed_channel_from_array`: integer channels are copied; float channels are copied when they are stacked.

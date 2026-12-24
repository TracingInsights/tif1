# CB2: the combined change on polars and on a cold cache

Review of the combined tree of 24 December 2026, 10:44 IST, against the control (702b260). All runs are on the
sandbox (4 cores, Python 3.13), between 10:43 and 11:22 IST. Nothing in `src` was changed. Tool:
`tools/perf/nemea_cb2_seams.py`. It serves the real files of the warm cache from a local HTTPS server, so the
production network code runs unchanged. "Requests" are GETs the server saw.

**Verdict: not ready. Three points to fix, each with a tested patch.** No cold or warm run in one process gave a
wrong value.

## Must fix

### 1. `tif1.utils` fails while a notebook still imports pandas (NM6 with NF2)

- Where: `src/tif1/core_utils/lazy_import.py:91-93` (`lazy_module`), reached from `src/tif1/utils.py:22-23`.
- Input: `import tif1` in a notebook (it starts a thread that imports pandas), then
  `from tif1.utils import to_timedelta; to_timedelta("1:23.456")`.
- Result: `AttributeError: partially initialized module 'pandas' ... has no attribute 'to_timedelta'`. With the
  second statement 0, 10, ... 190 ms after the first, 13 of 20 processes fail. The control: 0 of 20.
- Why: `lazy_module` hands out a module that another thread is still importing. NF2 closed this hole in
  `import_promoted` only. The control's `import pandas as pd` in `utils.py` waits for the other thread.
- Patch: `CB2_lazy_module.patch` (return the lazy proxy while the import runs). With it 0 of 20 fail. It also
  covers the other modules that use `lazy_module`.

### 2. A session sent to forked workers hangs or stalls after a cold load (NM12 with the network code)

`fork` is the default of `multiprocessing` on Linux up to Python 3.13. The changelog of NM12 says that
`multiprocessing` accepts sessions and that the other process "reads it from the same cache directory, or fetches
it". The control raises `TypeError` for the same call. The report and review of NM12 tested only a warm cache. Input in
all cases: `get_session`, `load()`, a few fastest laps, then `Pool(...).map(f, jobs)` with the session in each job.
The faults are the same on pandas and polars.

| Case | Combined tree | With the patch |
| --- | --- | --- |
| (a) one worker reads four laps of a driver (`laps.telemetry`) | no answer after 22 s (40 s in another run) | 0.15 s |
| (b) four workers read 40 single laps, pool started right after the loop | not finished after 22 s | 0.7 s |
| (c) the same, 1 s after the loop | 16 s | 0.7 s |

- (a) `async_fetch.py:130` (`_executor`): the child inherits the thread pool of the parent, but not its threads. The pool
  counts them as idle and starts no new ones, so the request never runs. The stack of the child is in
  `_prefetch_telemetry_payloads` -> `asyncio.run`. The cause is from this stack and the code. The control, which can
  only use a session inherited as a global, answered in 0.5 to 0.8 s, but it fetched a wave of 52 laps, so it does not
  take the same path.
- (b) `cache.py:4316-4341` (`adopt_cache`): cache writes stay open for up to 0.5 s. A child forked in that time
  inherits the write lock of the parent, and SQLite counts it as held in the child. Each cache write of the child
  then waits the whole `sqlite_timeout` (30 s). Smallest proof (`fork_lock`, timeout set to 5 s): one write, fork,
  `adopt_cache`, one write in the child: 5.02 s. After a commit: 0.00 s.
- (c) Every worker keeps the one write lock for 0.5 s after its write, so the workers wait for each other (from the
  code; the patch removes the delay). By reading: `spawn` and `forkserver` workers do the same, and `Pool` ends workers without exit hooks, so rows not yet
  committed are lost.
- (d) `first_wave.py:473-475` (`_StdlibClient._idle`): all children take the same open TLS connection. **A child can get the
  answer of another child.** With a session the children inherit as a global, the control returned a wrong lap in 2 of 3
  runs of 40 laps (`ALB` lap 2 held the data of `ANT` lap 2; `ANT` lap 3 held `DOO` lap 3), without an error. So this
  fault is older than the round. I did not see it with a pickled session (80 laps in two runs that ended), but the
  code path is the same. The server had 15 ms of travel time each way. The cause is
  from the code; the patch changes several things at once.
- Patch: `CB2_fork.patch`. In a forked child, `first_wave`, `http_session` and `async_fetch` forget the pools,
  connections, slots and locks of the parent. `cache.py` commits before a fork, and a cache opened by `adopt_cache`
  commits every write. With it: 0 wrong laps in 120 laps with the two kinds of session. Because (d) is rare, that is not
  a proof by numbers; the proof is that no connection is shared.
- If the patch is too large for this round: say in the changelog that a session of a cold load needs
  `multiprocessing.get_context("spawn")`. (c) stays then.

### 3. Laps read before `load()` start a download of the whole race (NM5)

- Where: `src/tif1/models_polars.py:3413-3414` (`_holds_lone_lap`). It counts all lone laps of the session, but `load()`
  resets only `_lazy_telemetry_waves` (`core.py:1951`), not `single_lap_drivers`.
- Input: polars, a cache with the session and the laps of three drivers only. A new process reads these three laps,
  calls `load()` and reads the fastest lap of a fourth driver.
- Result: 1,125 requests, 71 MB, 3.6 s. The control: 57 requests, 3.6 MB, 0.6 s. The values are the same. The
  review of NM5 saw the early full read, but as a read of the cache. With telemetry missing from the cache it is a
  download.
- Patch: `CB2_reload.patch` (count only the laps read since the last `load()`). With it 57 requests. The gain of
  NM5 stays: three cached laps after `load()` need 0 requests (control 1,125).

### Tests of the patches

On a copy with all three patches: 647 tests passed (all `test_nemea_*`, first wave, async fetch, HTTP session, cache,
season lookahead, lazy telemetry, polars without pandas), `ty` clean, and the cases `preload`, `fork_wave`, `fork_lock`
and `reload` give the right answer without the delay or the extra requests. The case `fork` (40 single laps) ran with
patches 1 and 2 only. `ruff` is clean on patches 1 and 2 and on patch 3. The patches have no new unit tests yet. Not run
on them: the whole suite, the perf gate, Python 3.11, 3.12, 3.14, 3.15, Windows, macOS.

## Optional

1. `first_wave.py:205` (`prefetch`): a looked-ahead file has 3 s, where a lone lap had the full timeout. A later file is
   requested again through niquests. Loop of 20 laps at 1 Mbit/s: 11.03 s against 11.09, two files fetched twice, and
   niquests is imported. Six laps with a first byte after 3.5 s: 16.6 s against 21.1, two files twice. At 4 Mbit/s: 2.6
   against 3.8 s, none twice. At 500 kbit/s: 21.8 against 21.2 s, two files twice (one run). So on a link of 1 Mbit/s or less the
   lookahead gains nothing and costs about 10% more data. A `wait_limit` argument, as `start()` has, would
   remove it.
2. A season loop that reads the fastest laps of the first four drivers per race fetches 36 lap files instead of 12 (2.0
   against 1.0 MB for three races), because the window is at 8 when the loop stops. The unread bodies (up to 8 per race)
   stay in memory until the session is collected. Say this in the changelog next to "up to 8 unread files".
3. Two sessions of one race with `enable_cache=False`: when the first is collected, its finalizer
   (`core.py:558`) also drops the bodies that the second one fetched under the same URLs. In my run 31 lap requests
   against 16 (this number includes unread files). Values are the same. Suggestion, not
   tested: remove a URL from `_lazy_lone_ahead` when its lap is read.
4. A looked-ahead file that is missing (404) is requested once more than in the control (4 against 3).
5. The reports of NM10 (`@FINAL@`, `@PARITY@`) and NM4 (`CHECKS_PLACEHOLDER`) in this tree still have open marks.

## Checked and fine

"Same" means equal class, schema, row hashes and order of the laps, control against combined.

- Cold loop, then all laps; two lone laps, a driver's wave, `car_data`, one more lone lap, then all laps: same on polars, each file
  fetched once. A second, offline process on the cache that each run wrote: same. The second flow also on pandas.
- The loop with a 403, a 404, a body that is not JSON, an answer after 5 s and a 503 among the looked-ahead files: same
  values and the same message for the missing lap, on both backends. Offline from that cache: same.
- Season lookahead and lone lookahead together (rounds 3 to 5): same, no file twice, on both backends.
- Session pickled and deep-copied while bodies wait: original and copies give the same laps on both backends, and `session.event`
  of the copy is an equal `PolarsEvent` (on pandas an `Event` with the same content). No pandas or numpy import on polars.
- Exit with four requests that take 8 s: the process ends in 0.02 s with nothing on stderr. An error in the loop: the
  same. `close_session()` in the loop: the next laps are the same.
- Proxy: the lookahead stays off, same requests, time and values. Offline and CI mode: by the tests of NM10.
- Warm, race and qualifying: four lone laps, one driver, a second lap set, all laps, `iterlaps()` over three drivers: same, with and
  without pyarrow imported (NM5 with NF4).
- Imports on a warm polars session: no pandas, numpy, pyarrow or niquests after `get_session`, `load`, lone laps, a
  driver, all laps, `session.event`, a driver colour, and a pickled copy that answers the same. None in the cold loop either.
- A pandas import that fails once, read by three threads: the other two now get pandas. In the control they get
  `AttributeError`. So the change of `import_promoted` is right, also after a failure.
- `session.event` inside tif1 and its charts: only `event["EventName"]`, `event["EventDate"].year` and `event.year`. All work
  on `PolarsEvent`.
- By reading: the slots do not collide with the season lookahead (it never fetches telemetry); the finalizer takes no lock;
  the 0 ms samples of ready slots cannot start a hedge early (`cdn._HEDGE_MIN_DELAY` is 1 s).

Not checked: the live CDN (NM10 measured it), columnar files and session bundles on the server, Python other than 3.13,
Windows, macOS, free-threaded builds. `fork` with threads is unsafe in general, also for polars itself; I tested only the
paths above.

Line for `tools/perf/README.md`: "`nemea_cb2_seams.py`: control against candidate on a local HTTPS server: lookahead, faults, slow
link, proxy, pickling, forked workers, exit, imports. Usage in the docstring."

## Verdict

- Not ready. Three faults to fix; each patch is in this directory, and all three pass 647 tests together.
- 1: `tif1.utils` fails with `AttributeError` while a notebook still imports pandas (13 of 20 starts; control 0):
  `CB2_lazy_module.patch`.
- 2: a session sent to forked workers after a cold load hangs, or each cache write waits up to 30 s:
  `CB2_fork.patch`. It also stops an older fault, where forked workers share a connection and can get a wrong lap.
- 3: laps read before `load()` can start a download of the whole race (1,125 requests against 57):
  `CB2_reload.patch`.
- No run in one process gave a wrong value, on polars or pandas, cold, warm, or with failing files.
- Best optional point: a longer slot limit for looked-ahead files on slow links.
- Not checked: the whole suite and the perf gate with the patches, the live CDN, other Python versions and systems.

# Review of NM2 (24 December 2026, tree as of 10:45 IST)

Verdict: 1 small point to fix if the change is taken. The report is complete, and PARTIAL is a fair verdict.

## Must fix

1. `src/tif1/cache.py:4154` (`Cache.clear`): it does not drop the rows that were read ahead. `_walked_driver_row`
   accepts a waiting row when `(driver, rowid, length)` match (`cache.py:3538`), and after `clear()` SQLite gives the
   same rowids again.
   Input: a temporary cache with 10 drivers whose rows do not compress (random samples, 3,000 per lap). Read the
   first 7 drivers in order (3 rows wait), call `cache.clear()`, store other samples of the same shape for all
   drivers, read the eighth driver.
   Result: `get_driver_merged_frame` returns the samples from before `clear()`. The control returns the new ones.
   Fix: `self._row_walk = None` in `clear()`, as `_release_resources` does, and a test. With real laps, two versions of
   a row rarely compress to the same length, so this is unlikely. It is one line and the answer is wrong.

## Optional

- `_row_walk` also survives when a script stops in the middle of a window: about 18 MB stay on the global cache until
  the next other read. The report says so. A script that reads 7 to 9 drivers and then draws charts keeps them.
- `test_rows_read_ahead_do_not_outlive_the_tier` clears the cache and reads an empty tier, so it cannot see the
  fault above. Store new rows of the same length in it.

## Checked and fine

- Loops over all 20 rows of the 2025 Bahrain race, in order and reversed: equal to rows read one at a time.
- Four threads that walk the same session at the same time from different starts: every frame is right, and no row is
  handed out twice.
- A fork in the middle of a window: the child reads its own rows, the parent continues, nobody hangs.
- `close()` with reads in flight returns after 10 ms, and a read after it gives None. The interpreter exits normally
  with rows waiting.
- A row that is rewritten while it waits (new rowid) is read again.
- One worker, Pyodide or no pyarrow codec: no window is started. The only cost is one index query per read.
- Offline or no cache: `conn` is None, and the method returns before the new code.
- Polars is unchanged, and no import is added.
- The claims match the tables. The report shows the losses (7 drivers: 0 of 8, +45 MB) and that only 6 of 11
  sessions gain over `session.drivers`.
- Advice: leave NM2 out. The gain is 17 ms in one kind of loop in about half of the sessions, for about 100 lines of
  state and a real loss in a loop that stops early. With NM3 the second loop over the same drivers does not use this
  path at all.

## Second look (10:55 IST)

**Ready** as code: `clear()` and `invalidate("telemetry")` drop the waiting rows. My probe now gets the new samples, and
the thread, fork, close and exit checks still pass. The integrator decided at 10:46 IST not to take NM2. I agree.

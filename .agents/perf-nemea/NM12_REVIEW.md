# Review of NM12 (24 December 2026, 10:19 IST)

**Ready.** No wrong value, dtype, index or class found.

## Must fix

Nothing.

## Optional

1. `core.py`, `Session.__getstate__`: `hand_over_cache()` calls `Cache.flush()`, which joins the background frame
   writers. The first `pickle.dumps(lap)` or `copy.deepcopy(session)` after a cold `fetch_all_laps_telemetry()`
   waits until the frame tier is written. That is right for the other process, but the report does not say it. Add one
   line to the notes.
2. Changelog: say that every pickled object brings its session and the laps table (about 0.4 MB for a race). A
   `Pool.map` over 1,000 separate laps pays for it per chunk. The report says it, the changelog text does not.
3. Colour overrides that a user set for a session (`plotting._get_session_overrides`) belong to the session
   object, so they do not travel. I read this in the code and did not run it. One line in the notes is enough.
4. The three points under "Found outside my scope" are real. Point 1 (a pickled polars `laps` has
   `session` None) is what a polars user meets first after reading the changelog. I saw it too: polars laps,
   telemetry and results come back without a session, `PolarsLap` and `Session` come back with one. The changelog
   text names only pandas objects for this, so it is correct as written.

## Checked and fine

- Real cache, both backends, 2025 Bahrain race: one lap and one session sent through `multiprocessing` pools
  with `fork`, `spawn` and `forkserver`: same class, shape and speed sum as in the parent.
- Race and qualifying, both backends, `pickle` and `deepcopy` of a loaded session against the original: merged
  telemetry of a driver, a fastest lap, `car_data`, `pos_data`, laps, results, weather, race control, track and
  session status, `drivers_df`, `get_fastest_laps_tels`, `t0_date`, `session_info`, `total_laps`, `event`,
  `session_start_time`. All equal, with dtypes.
- `copy.copy` shares, `deepcopy(laps)` keeps the session as before. A subclass of `Session` stays its class.
- 15 pickles in a thread beside `load()`, `results` and `car_data`: no error.
- By reading: the half-built `laps` in `__setstate__`: only its type and `object.__setattr__` are used, and the laps end up
  bound to the unpickled session.
- Forked child, by reading: the parent's transaction is not committed, the child opens its own connection, the parent's
  object is held so that no finalizer closes it.
- The plotting mapping of 8 cached sessions (race, sprint, qualifying, FP2, 1998, 2010) is equal on both backends.
- By reading: the new tests cannot pass on the control (`TypeError`, `KeyError`). The child process test blocks the network.
- Not checked: Windows and macOS (read only, the paths are compared as text and opened with `Path`), joblib.
- My probes ran on the laptop from 09:27 to 09:29, before laptop runs were stopped.

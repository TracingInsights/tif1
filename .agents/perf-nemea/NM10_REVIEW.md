# Review of NM10 (24 December 2026, 10:59 IST)

**Ready.** No wrong value, dtype, index or class found. No file is fetched twice in the normal case.

## Must fix

Nothing.

## Optional

1. Slow link. A slot waits at most 3 s (`first_wave.WAIT_LIMIT`), and now the loop's own lap goes through a slot too
   (note 4 of the report). I simulated a link that all requests share, 12 drivers, 60 KB per file, in the author's test
   setup on the sandbox: at 60 KB/s the loop takes 13.1 s against 12.1 with the lookahead off, at 125 KB/s 6.3 against
   5.9, with one file fetched a second time over niquests in both cases. At 500 KB/s both take 1.5 s with no extra
   request. So the cost is small, but a `wait_limit=timeout` argument on `first_wave.prefetch` (it exists on `start`)
   removes it. It is one line outside your scope: a good follow-up for the integrator.
2. User docs. `docs/concepts/sessions.mdx`, `docs/api-reference/config.mdx` and `COMPATIBILITY.md` say that
   `lazy_telemetry_lookahead` is the number of drivers fetched ahead (default 1). For a loop of lone laps the window is
   now 2, 4, then 8 whatever the value, but for `0`. Give the integrator a sentence for these three files, not only for
   `AGENTS.md`.
3. `fastest4` is slower on both backends (loop 116 -> 130 ms, 2 of 5, and 97 -> 125 ms, 1 of 5) and `laps_loop` on
   pandas lost 5 of 5 walls (548 -> 588). The report now says that no A/A run proves the cause. By reading, these flows
   start no lookahead: `laps_loop` is an `iterlaps` walk, and named drivers out of order add only one pass of
   `_personal_best_laps`. A trace that counts the requests of `fastest4` in both arms would settle it without a timing.

## Checked and fine

- `_personal_best_laps` against `pick_drivers(d).pick_fastest()` on 8 cached sessions (races, sprint, qualifying, FP2,
  Monaco 1998, Monza 2010), both backends: the same lap for every driver.
- The table agrees with `NM10_ab_pandas.json` and `NM10_ab_polars.json`.
- Only cold sessions reach the code: `_lazy_lone_lap` returns None when the cache serves the session. `offline_mode`,
  `ci_mode`, `lazy_telemetry_lookahead=0` and Pyodide fetch nothing ahead. An error in the lookahead is logged and the
  lap is fetched as before.
- Without a first-wave client (`cdn_first_wave=False`, a proxy) `first_wave.prefetch` returns `[]` or releases its slots,
  and the lap is an ordinary request.
- Bodies left over: dropped when the loop leaves the order, on `load()` and when the session is collected. The finalizer
  takes no lock and holds no reference to the session. Two sessions of the same race share slots by URL; the worst case is
  one more request.
- Interpreter exit: the threads are daemons, the finalizer has `atexit = False`.
- The tests count requests per file and compare the frames with an eager load.
- The one failed run (`test_a_wave_and_fetch_all_take_the_bodies[pandas]`, a file requested twice): by reading, the
  explanation in the report fits. `first_wave._run_prefetch` reads the global `_client` when its thread starts, so a late
  thread of the previous test asks the next test's fake client; the fixture now joins those threads before `reset()`. In
  one session I found no path that queues a file twice: URLs already queued stay in `_lazy_lone_ahead`, and drivers with a
  lone lap or a finished wave are skipped. A slot that misses its 3 s gives a second request, but the fake client answers
  at once. I did not reproduce the failure.
- By reading only: fork while a slot is open. The child waits at most 3 s, then asks niquests, as for the first wave.
- Not checked: the real CDN, Windows, macOS, Python versions other than 3.13.
- My lap check ran on the laptop at about 09:30, before laptop runs were stopped. The simulation ran on the sandbox.

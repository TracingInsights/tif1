## Summary

Mycenae performance round: 20 ideas, each measured in interleaved fresh-process A/B runs
against the tip of #127. 16 are in (three of them in part: M10, M12, M18), 3 were rejected and 1 was left out.
This branch builds on #127, so merge #127 first.

Combined, whole process, 8 interleaved pairs, warm cache, 2025 Bahrain race:

| Script | Before | After | Pairs won |
| --- | --- | --- | --- |
| Every session chart, drawn twice (pandas) | 13.49 s | 5.60 s | 8/8 |
| Lap methods (pandas) | 740 ms | 610 ms | 8/8 |
| Lap methods (polars) | 495 ms | 291 ms | 8/8 |
| Telemetry methods (polars) | 395 ms | 248 ms | 8/8 |
| Five Ergast queries (polars) | 940 ms | 257 ms | 8/8 |
| Four sessions with all telemetry (polars) | 441 ms | 378 ms | 8/8 |

Other pandas scripts do not change.

What gets faster (each change measured alone, 2025 Bahrain race, warm cache unless noted):

- **Charts.** First call: race launch ratings 2828 -> 353 ms, lap-time distribution
  1218 -> 190, heatmap 946 -> 176, top speeds 562 -> 123, throttle 711 -> 269, downforce
  348 -> 245, telemetry comparison 247 -> 207. `import tif1.charts` 716 -> 15 ms (pandas and
  pyplot load with the first chart). The figures are the same, except the lap-time distribution
  (see Fixed).
- **Ergast on polars.** Five warm queries: 996 -> 294 ms and 140 -> 57 MB.
- **Polars telemetry.** All drivers from the cache 117 -> 83 ms; a cold one-driver script on a
  local throttled CDN 1330 -> 1078 ms.
- **Fastest laps' telemetry.** Repeated queries 2-5 ms instead of 30-75 ms.
- **Async calls on polars.** `get_fastest_lap_tel_async()` 137 -> 12 ms.

Reliability: a process that stored data and sat idle no longer blocks the cache writes of other
processes, and writes survive a killed process (committed after 0.5 s).

Dependencies: newest pandas, polars, niquests, orjson, pydantic and pyarrow; typer stays below
0.29. This replaces #132. It is not a speed-up: `get_session` on polars takes about 2% longer.

Fixed: a polars session in a notebook could fail with `partially initialized module 'pandas'`
right after `import tif1`.

Fixed: `plot_laptimes_distribution` raised `ValueError` for a race with laps on intermediate or wet
tyres. It also drew the violins at 1/20 of their width, beside the dots: they are now full width,
centered and see-through.

## Behavior to know

- Bar charts return a figure that is laid out but not drawn; `savefig` and `show` draw it.
- `import tif1.charts` alone no longer imports pandas or pyplot.
- On polars, numpy arrays from a `get_fastest_laps_tels()` frame can be read-only.
- `lap.frame` in an `iterlaps()` loop shows the laps as they were when the loop started.

## Tests

- Unit suite: 5,422 passed, 26 skipped. Property tests: 102 passed (Python 3.13).
- Chart tests on Python 3.11 and 3.14: 410 passed on each. The tests of this round with the import,
  startup and cache tests, before the last chart edits: 1,406 passed on each.
- Performance gate: 0 of 120 phases regressed. Its pandas `results` phase varies: an earlier run
  went over the limit (16.3 ms, limit 15.7). Timed directly it is not slower (17.2 ms, 18.1 before).
- Session surfaces compared with the tip of #127 on both backends: 0 differences.
- Figures: 0 differences, except the lap-time distribution, which changes on purpose.
- `ruff`, `ty` and the pre-commit hooks pass.

Reports, reviews and raw numbers: `.agents/perf-mycenae/` (`RESULTS.md` first).

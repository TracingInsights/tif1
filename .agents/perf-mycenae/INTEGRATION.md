# Mycenae integration list

Review reports: `reviews/M<k>.md` (copied here at the end of the round).
Take a change only when its report has final numbers for the final code.

| item | what to do before merging it |
|---|---|
| core | `Session._schedule_frame_materialization` writes to the SQLite cache with `enable_cache=False` (older than this round; lazy waves have it). Return early when the cache is off; add a test. M1 exposes a chart to it. |
| M1 | needs the fix above; test the chart on the batch path; report `savefig` and wall |
| M5 | `flatten_rows(None)` raises on a `null` row list: pass `or []`; time `get_driver_standings(lib="polars")` |
| M8 | `AGENTS.md`: `add_track_status` no longer imports numpy; time a session with 20-30 status changes |
| M11 | rerun A/B and parity on the final `cache.py`; blank line for `ruff format`; log `sqlite3.Error` as a warning |
| M12 | measure warm reads of the new rows without pyarrow; explain the two failed tests |
| M13 | rerun parity on the final code; judge by the script's wall |
| M20 | reject unless the wall is no worse |
| scratch | do not collect `.scratch/`, `.m20*` and similar files |

Added at 19:10 IST from the reviews (each author has the review as `REVIEW.md`):

- M2, M3: `draw_without_rendering()` leaves `fig.dpi` at 72 when
  `savefig.format` is pdf/svg/ps. Measure with the canvas's own renderer.
- M4: `test_importing_charts_does_not_import_seaborn_or_scipy` now checks
  nothing; load every chart module in it. The import gain does not reach a
  script that draws a chart: the changelog must say so.
- M6: `test_frame_equals_pandas_inference[laps]` cannot pass as written.
- M15: polars `to_numpy` after the call 0.1 -> 54-71 ms (check what moved);
  three-driver query on pandas won only 3-4 of 8 pairs.

## Final verdicts as they land

- **M8 PARTIAL**: take `add_track_status` and `get_weather_data`, together with
  the numpy import before the decode pool in `cache.py::_decode_payload_rows`
  (suggested in the report, never run). Rerun the polars `lap_methods` A/B on the
  combined tree: without that line its wall got worse (560 -> 606 ms, 2/8). M15
  rewrites the same query, so measure the two together.

Second batch of reviews (19:15 IST):

- **M7 READY** by reading. Optional: a non-string `team` now raises.
- M9: a timezone-aware or period column gives a broken frame. Raise in
  `_direct_frame_from_columns` for both dtypes: this also repairs `rule=`,
  which has the defect in the control.
- M10: every new test fails (`pl.Series(values, dtype)` needs `dtype=`).
- M16: two of the four unmap calls and the 16 MB bound have no test. The memory
  is page cache, not a duplicate: say so, and reconsider whether it is a win.
- **M17: do not merge while a forked child can commit the parent's open
  transaction** (`cache.py:2092`): it risks a damaged cache.
- **M18: do not merge while `laps_async()` can return an empty cached table**
  after an outage (`core.py:5744`).
- **M20 REJECT**: no source change to take. `load()` is faster on pandas (8/8),
  but the cost moves to `results` (0/8) and the script's wall does not improve (3/8).
- **M11 SHIP** (polars only). `all_tel` 116.7 -> 83.2 ms (8/8), wall 347.8 -> 311.9
  (8/8); notebook wall 513.5 -> 466.5 (7/8); parity 0/131; 378 tests passed.
  - `cache.py` was reformatted after those runs (whitespace, by its report):
    rerun its tests, `test_cache_invalidate_scopes` and `ruff format` here.
  - Log `sqlite3.Error` on a row as a warning.
  - M12's writer can cancel this win (rows that polars' own file writer wrote
    are rejected by the stream reader): run `tools/perf/m11/probe_ipc_pool.py`
    on the combined tree.
- Harness lint to fix here: unused `noqa` in `heavy.py`, matplotlib alias in
  `mycenae_survey.py`.
- **M5 SHIP** (Ergast on polars). `ergast` flow wall 996.4 -> 294.3 ms (8/8),
  peak RSS 140 -> 57 MB; 760 answers, 0 differ; parity 0/131 and 0/133.
  - The `null` row-list fix from the review is NOT in: apply `or []` here
    (`interface.py`, two calls of `flatten_rows`) and add a test.
  - Pandas wall median 614.8 -> 635.6 (5/8 won, steps equal): repeat that A/B on
    the combined tree.
  - With M6: `flatten_rows` must keep returning lists with float NaN.
  - Follow-up: `Session.driver_standings`/`constructor_standings` on polars.
  - The SIGTERM at 18:43 in its notes was my restart of the queue.
- **M13 REJECT**: no source change to take (circuit wall 2/8, lap_methods 5/8).
- **M1 SHIP**: first call 2828 -> 353 ms, wall 6628 -> 1848
  (8/8), 9/9 figures identical. Needs the `enable_cache=False` fix in `core.py`.

## Integration tree

`mycenae/integ` (branch `perf/mycenae`, uncommitted), because M19 uses `work/`
for its scratch files. In so far: the #127 fixes, M1, M5, M8, M11, plus: no
frame writes with `enable_cache=False`, `or []` for null row lists, the native
decoder's arguments loaded before the pool, and a warning for an SQLite error
on a pooled row (`test_mycenae_integration.py`, `test_mycenae_m11.py`).
- M1 with M2: when M2's `_common` label functions no longer draw, delete M1's
  copies (`_expand_xlim_to_labels`, `_flip_overflowing_labels`).
- **M15 SHIP**: polars wall 474 -> 381 and 478 -> 334 ms (8/8), repeat calls
  31-77 -> 2-5 ms (8/8), pandas wall no worse (5, 5, 6 of 8); parity 0/98 with
  its own tool on both backends. In `integ` since 20:00 IST. Its author did not
  read the review; I checked the open points. Measure with M8 (same query).
  - Review findings 1-3 are answered by the final report. Finding 4 is open: a
    polars process without numpy that asks for 24 laps or fewer now decodes them
    one at a time in every caller of `_fetch_telemetry_batch_from_refs`. Measure
    a cached qualifying session without frame-tier rows. RESOLVED 20:02: the read is now
    opt-in (`numpy_free=True`, only `get_fastest_laps_tels`), with a test.
- **M14 REJECT**: no source change. A 2.1 GB cache costs at most 0.15 ms more
  than a small one. Only polars `all_tel` with the file out of the page cache is
  slower (160 ms). M11 changes that read: rerun `mycenae_m14_large_cache.py`'s
  eviction case on the combined tree.
- **M9 SHIP** (`resample_channels(new_date_ref=)`): pandas 8.3 -> 1.9 ms, polars
  53 -> 3.3 ms first call (8/8); wall 7/8 and 8/8; 2,502 own cases, 0 differ. In
  `integ` since 20:11 IST, with two fixes of mine: `_direct_frame_from_columns`
  refuses timezone-aware and period columns (also repairs `rule=`), and the
  result has its own index objects. Tests in `test_mycenae_m9.py`.
- The authors of M9 and M15 did not open `REVIEW.md` (it was not in their
  brief). So I check every "must fix" of a review myself at integration.

Third batch of reviews (20:10 IST: `integ.md`, `M12b`, `M16b`, `M17b`, `M18b`, `M19`):

- Combined tree: no wrong value found. Fixed at 20:12: every telemetry wave now
  passes `use_cache=False` with `enable_cache=False`; `is_pandas_frame`,
  `is_pandas_series` and `_is_missing` survive a half-imported pandas (a notebook
  preload thread; the control has this fault); one warning per read for SQLite
  errors; tests for these, for a `null` simple answer and for M1 on a warm cache.
  The parity tools of M1, M5, M9, M11 and M15 are in `tools/perf`.
- Still to do: full unit suite, both `delphi_parity.py` compares, the M1/M5/M9/M15
  tools, perf gate. Judge `lap_methods` on polars by the wall. Time the numpy
  lines of `cache.py` on their own (M15 bypasses them there) or say "not measured".
- Docs: `AGENTS.md` (M5, M8, M11, M15 texts), the seam table's `where` for the
  stream reader, `CHANGELOG.md`; name two visible differences: a polars
  `to_numpy()` after `get_fastest_laps_tels()` can be read-only, and the
  race-launch figure is not drawn until `savefig`/`show`.
- M12: code ready. In two tests, make `_write_polars_ipc_arrow` raise.
- M16: write the two missing tests (16 MB bound; one to three drivers).
- **M17: a forked child still commits on the inherited connection.** Fix here or
  leave it out.
- M18: `laps_async` finding fixed by its author. The pandas fault it exposed is
  fixed in `integ`. Name the `Date` difference for a null `LapStartDate`.
- M19 READY. Its report must name the ~2% slower polars `get_session` (4/24).
- M17 plan (20:14): take it, because an idle process now blocks every other
  writer for up to 30 s and a killed one loses its rows. Conditions: keep the pid
  of the process that opened the connection and start the commit thread only
  there; turn the test round (a child starts no thread); pin `_COMMIT_DELAY_S` in
  the four old tests that count pending rows; pandas `laps` wall no worse.
- **M6 SHIP** (Ergast on pandas), on the phase rule: a season of results 42.0 ->
  27.2 ms, lap times 6.6 -> 3.5 ms on a repeated call (8/8); wall no worse (4/8).
  1012 answers, 0 differ. In `integ` since 20:15 IST, with tests that the typed
  route runs. Claim no wall win.
- **M16: author says SHIP, I leave it out** (20:17 IST, 23 December 2026).
  Peak RSS falls 20-25% (8/8), but the saving is only clean page-cache pages of
  the cache file, which the kernel frees by itself under pressure; anonymous
  memory does not fall. It costs a little: polars `all_tel` 117.1 -> 122.4 ms
  (8/24), in-process time 265.4 -> 270.1 (6/24). Its polars half rewrites the
  batch read that M11 replaced. Its patch stays in `mycenae/patches/M16.patch`.
  Revisit if a user meets a hard RSS limit.
- **M4 SHIP**: G-G diagram wall 1448 -> 1222 ms (7/8), `import tif1.charts` alone
  716 -> 15 ms (8/8, a deferral: say so), first chart wall 1032 -> 967 (6/8); 10
  figures, 0 differ; 18,000 hulls, 0 wrong. In `integ` since 20:19 IST. I fixed the
  review's points: the import guard loads every chart module again, only a
  missing scipy leaves the driver loop (figure closed), the determinant rule.
- **M12 PARTIAL**: the writer half is in `integ` since 20:22 IST (merged with M11
  by hand-checked three-way merge, no conflict). Cold `driver_tel` wall 1329.8 ->
  1078.1 ms (8/8), two waves 1487.7 -> 1375.3 (7/8), at exit. Warm reads no worse on
  one driver (227 -> 230, 3/8); `all_tel` not conclusive: **measure M11 + M12
  together on rebuilt rows** (`m11/probe_ipc_pool.py` and `all_tel`). Tests now fail
  when the new writer silently falls back, and read earlier releases' rows too.
  Numpy half rejected.
- **M10 SHIP on polars** (pandas half rejected): `iterlaps` first call 51.0 -> 23.2 ms
  (7/8), notebook wall 415 -> 401 (7/8); 0/131 and 16/16 own digests equal. In `integ`
  since 20:22 IST (merged with M8 and M9, no conflict), plus a test of the three calls
  that slice the frame late. Named difference: during a loop, `lap.frame` shows the
  laps as they were when the loop started.
- **M3 SHIP**: distribution wall 2713 -> 1242 ms, heatmap 2042 -> 1249 (8/8 both); 10
  figures, 0 differ. In `integ` since 20:24 IST. I fixed: `_common.lay_out` keeps the dpi
  (use it for M2 too), swarm offsets stay masked arrays, the digest tolerates the last bits.
  The violins were 1/20 of their intended width (kept at first, changed later, see the end).
  Check: does the chart raise on a race with INTERMEDIATE laps (old behaviour)?
- **M17 SHIP** (reliability, no speed claim). In `integ` since 20:24 IST. Its author fixed the
  fork finding with `_prefetch_pid`, which a prefetch in the child rewrites; I gave the
  connection its own pid. Old tests that count pending rows pin the delay.
- **M2 SHIP**: 8/8 on first call, first savefig, second call and wall for all four charts;
  66 figures equal. In `integ` since 20:28 IST, with `_common.lay_out` (dpi), one label loop
  shared with M1 (its two copies are gone; re-check M1's launch time), a team lookup test and
  `bar_label` tests. Named: canvas not rendered on return; no `Team` column -> `KeyError`.
- **M7 SHIP** (phases only, no wall claim): payload-built polars laps 30.5 -> 22.1 ms, one
  driver 20.4 -> 11.0. In `integ` since 20:28 IST; a team that is no string keeps its laps;
  the plan spy has a positive check.
- **M19 SHIP as a dependency bump**, not a speed win; polars `get_session` ~2% slower with the
  new versions (126.4 -> 129.2, old won 20/24; its report says "no change"). In `integ` since
  20:28 IST; the TLS wrapper returns niquests' value and has a test on the real adapter.
  New versions live in `$R/venv-M19`: run the full suite on them.
- **M18 PARTIAL**: async twins read the cache first; polars `get_fastest_lap_tel_async` first call
  120.8 -> 12.1 ms, wall 382 -> 259 (8/8); polars `load_async` wall 244 -> 232 (7/8); pandas first
  calls faster, wall unchanged. The notebook-card and lap-cache parts were dropped. In `integ`
  since 20:29 IST. Its final version (no `Date` difference for unknown clocks) taken at 20:47 IST.
- 20:55 IST, owner: "fix all". Fixed the wet-race `ValueError` of the lap-time distribution (every
  compound of the race is in the legend) and the `KeyError` of two bar charts without a `Team` column.
- 21:02 IST, owner: draw those violins at full width, with the team color a bit transparent so that
  the dots are fully visible. Done with `dodge=False` and an opacity of 0.35 (0.25 and 0.5 compared
  on the dark and light themes). The distribution figures now differ from the control on purpose.
- 21:10 IST: last run on the final code. Unit 5,422 passed and 26 skipped, property 102, chart tests
  410 on 3.11 and 3.14, gate 0 of 120 phases, figures equal except the lap-time distribution.
- Pull request base: `main`, because the CI runs only for pull requests into `main`.

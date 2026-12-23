# Mycenae hypotheses

Control: 9cf7edb, the tip of PR #127. Numbers are fresh-process times from
`tools/perf/mycenae_survey.py` on 2026-12-23 (laptop load 12-19), "first /
second call" in ms, warm and offline. They show where time goes; re-measure
before you rely on one. Each section names the files it may change ("Scope").

## Charts (always drawn from a pandas session)

Rule for M1-M4: figures stay identical. Compare the control's and your
figure's artists, and the Agg pixel buffer (SHA-1), for the race and the
qualifying session. Corinth C6 (`.agents/perf-corinth/C6.md`) and
`tests/unit/test_chart_scatter_parity.py` show how. Time the call and a
`savefig`; survey flow: `charts` (copy the steps you need into a short script,
the whole flow takes 22 s).

**M1. `plot_race_launch_ratings` is 4.8 s / 3.5 s.** The other bar charts take
0.1 s. Profile it: lap-1 telemetry per driver, the car/tyre image loading and
resizing in `assets`, per-driver pandas selections. Scope: `charts/performance.py`
(this function and `_lap1_threshold_times`), `assets.py`. M2 owns the rest of
`performance.py`.

**M2. `plot_top_speeds` 880 / 1184, `plot_throttle_distance` 1066 / 958,
`plot_downforce_levels` 347 / 522, `plot_telemetry_comparison` 432 / 355.**
Find the per-driver or per-lap work and do it once in numpy, or read whole
driver rows from the tier. A second call that costs as much as the first means
nothing is reused. Scope: `charts/top_speeds.py`, `charts/telemetry.py`
(comparison only), `charts/performance.py` (throttle, downforce), `_common.py`.

**M3. `plot_laptimes_distribution` 1154 / 766 and `plot_laptime_heatmap`
941 / 162 import seaborn and scipy.stats.** C6 removed them from the scatter.
Do the same for the heatmap, then for the violin + swarm if the figures can
stay identical (KDE and swarm layout). Ship the heatmap alone if they cannot.
Scope: `charts/lap_times.py`, `_common.py` colormap registration.

**M4. `import tif1.charts` is 1418 ms, and `plot_gg_diagram` 506 / 195.** Use
`-X importtime`: pyplot, `matplotlib.colormaps`, every chart module. Make the
package load chart modules on first use, defer what a chart does not need, and
draw the convex hull without scipy if the hull is identical. `import tif1` and
`tif1.plot_*` must keep working, and `from tif1.charts import plot_x`. Scope:
`charts/__init__.py`, module-level imports of `charts/*.py`,
`charts/telemetry.py` (gg diagram).

## Ergast

**M5. `Ergast(result_type="polars")` builds pandas frames and converts them.**
It imports pandas and pyarrow (~450 ms) in a polars process. Build the polars
frames from `structure.flatten_rows` directly. Every value, dtype and null must
equal the control's across all endpoints and several seasons (1950s, 1990s,
2010s, 2024-2026). Fall back to the pandas route for anything not reproduced.
Fetch what you need once into your own cache copy; Jolpica allows few requests,
so prefer Stats-backed queries. Scope: `ergast/interface.py`,
`ergast/standings.py`, a new module.

**M6. The pandas Ergast build.** `get_race_results(season=2024)` spends ~50 ms
warm after the reads: half `flatten_rows`, half 25 small `DataFrame`
constructions (Corinth C3, section 6). Also profile `get_lap_times` and
`get_pit_stops`. Build once and slice, or build blocks directly. Scope:
`ergast/structure.py`, `ergast/frames.py`, `ergast/router.py`. M5 owns
`interface.py`: if you need a line there, describe it in the report.

## Polars sessions

**M7. The first polars query plan of a process costs 35-55 ms**, in
`_process_polars_laps` and the helpers around it (Corinth C2, section 6). It
runs when laps are built from payloads: cold modern sessions and every
Ergast-only season. Rewrite it on eager Series kernels, as Elis E6 did for
telemetry. Measure with a cache whose laps tier row is removed (your own copy).
Scope: `core_utils/helpers.py` (laps functions).

**M8. Polars first calls: `add_track_status` 156 / 0.6, `laps.get_weather_data`
103 / 0.5, `lap.get_telemetry` 32.** The second calls show the work is tiny, so
the first pays an import (numpy) or a query plan. Use lists, `bisect` or eager
Series kernels. Scope: `models_polars.py` (these methods and their helpers).

**M9. `resample_channels(new_date_ref=...)`: pandas 33 / 14, polars 47 / 15.**
The `rule=` form is 4 ms. Replace the pandas chain and the polars equivalent
with the gathers Delphi D6 and Naxos N3 use (D6 section 6 sketches it). Values
must stay bit-identical. Scope: `models.py::_resample_onto_dates` and its
polars twin.

**M10. `iterlaps()`: polars 64 / 57 ms for 1128 laps, pandas 49 / 33.** Polars
pays ~50 us per lap, much of it `slice(position, 1)` that most loops never
read. Make the one-row frame lazy or cheaper, keep `PolarsLap` behaviour, then
look at pandas (Naxos N6 lists what is left there). Scope: `iterlaps` and the
lap classes in `models_polars.py` and `models.py`.

**M11. The pooled polars tier read starts 64 extra threads.** `pl.read_ipc`
runs `scan_ipc().collect()` (Naxos N5, section 6): ~3 ms at exit plus the
start-up. It is used for four or more drivers. Find a read without that engine
that still scales (one read over concatenated streams, the eager reader on a
GIL-releasing path, a native reader in `native/`). Workloads: polars `all_tel`,
`notebook`. Scope: `cache.py` polars tier read. M14 and M17 also touch
`cache.py`: keep to these functions.

**M12. Polars cold loads: numpy inside the wave, pyarrow at the end.** The
frame-tier writer imports pyarrow for the IPC rows and the build imports numpy
while downloads run (Naxos N8, section 6). Write the rows with polars' own
eager writer if the bytes read back the same through both readers. Measure
offline first (the writer alone, bytes, imports), then at most 5 cold pairs.
Scope: `cache.py` polars tier writer, the polars frame build in `helpers.py`.

## Pandas sessions

**M13. First calls after `load()`: `session.drivers` 49.5 / 0, `get_driver`
35 / 0.5, `pick_track_status` 26 / 2.5, `laps.get_pos_data` 17.7 / 3.4,
`circuit_info` 47 / 0, `event` 8.7 / 0.3.** Find what each first call imports or
probes (pyarrow.compute, `pyarrow.pandas_compat`, Arrow string kernels) and
avoid it. Check that the cost does not simply move to the next step: judge by
the wall of a script. Scope: `core.py` (these properties), `models.py`
(`pick_track_status`, position data), `core_utils/circuit_info.py`.

**M14. A large cache.** Benchmarks use a 300 MB cache; the real one here is
2 GB. Measure `get_session`, `laps`, `driver_tel` and `all_tel` on a copy of
`~/.cache/tif1/cache.sqlite` (never open the original with tif1; copy it to
`$R/cache/M14`, check `df -h /` first, stop if less than 6 GB would remain,
delete it at the end). Look at open time, schema checks, pruning or size scans,
index use (`EXPLAIN QUERY PLAN`), WAL size and migration of old tiers. Scope:
`cache.py` open, probe and maintenance paths.

**M15. `get_fastest_laps_tels` repeats its work: pandas 102 / 37, polars
50 / 60.** The second call of the same query rebuilds everything. Find what is
rebuilt (lap selection, 20 per-lap frames, the concat) and make both calls
cheaper. Returned frames must stay independent of each other. Scope: `core.py`
fastest-lap functions.

## Across flows

**M16. Memory.** Four sessions plus two `fetch_all_laps_telemetry()` calls peak
at 475 MB (pandas) and 493 MB (polars). Find what is held twice (compressed
rows, decompressed buffers, decoded columns, memo) and drop it when it is no
longer needed, without slowing `all_tel`. A win is 15% lower peak RSS with the
wall no worse. Naxos N5 rejected releasing memos at exit. Scope: `cache.py`
memo classes, `core.py` telemetry memo.

**M17. Several processes on one cache.** Scripts and notebooks run side by side.
Measure 4 warm readers at once, and a writer beside readers: lock waits,
`database is locked` retries, WAL checkpoints at close. Start at most 4 small
processes, inside one wrapper call. Fix what tif1 controls. Never risk
corruption for speed. Scope: `cache.py` connection, transaction and close code.

**M18. `load_async` and running event loops.** Compare `load_async()`,
`laps_async` and the sync calls inside a running loop (Jupyter) with the plain
sync path, warm: imports (asyncio, nest_asyncio2, ssl), work done on the loop,
repeated setup per call. Warm async calls should cost what sync ones do. Scope:
the async twins in `core.py`, `_run_coroutine_sync`, `jupyter.py`.

**M19. Newest dependencies.** PR #132 bumps pandas 3.1.2, polars 2.2.0, numpy
2.5.5, pyarrow and others but fails: it raises the emscripten floors above what
Pyodide ships, and `SEAMS` pins old versions. Issue #129 reports
`importlib.resources` imported by a warm pandas `get_session`. You may create
one virtualenv, `$R/venv-M19` (`uv venv` + `uv pip install`, about 500 MB, check
`df` first, delete it at the end), and may edit `pyproject.toml`, `uv.lock`
(`uv lock --upgrade-package`) and the seam table. Deliver: is each upgrade
faster or slower on the warm workloads with the same tif1 code, which tests
fail and why, fixes for tif1's side, and a correct bump.

**M20. Weather and race-control tables on a polars cold load.**
`Session.weather` and `race_control_messages` in `core.py` type their columns
with `with_columns` plans (~3 ms each, more for the first of a process), and so
does the per-driver laps route. Move them to eager Series kernels or typed
lists. Pandas twins too if they are slow. Measure with a cache whose session
tables are removed or never built. Scope: `core.py` lines around those two
properties and the raw-table loader they call.

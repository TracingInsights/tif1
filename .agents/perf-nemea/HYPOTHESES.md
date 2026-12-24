# Nemea hypotheses

Control: main at 702b260, after Mycenae. Numbers: `tools/perf/nemea_survey.py`, fresh process, warm,
offline, 24 December 2026, first / second call in ms. They show where time goes: re-measure before
you rely on one. "Scope" names the functions you own. If you need a line elsewhere, say so in the
report instead of editing it.

**NM1. Huge-page buffers stall when memory is fragmented (pandas).** `cache._huge_page_decompress`
(Gortyn G1/G6) maps 2 MB pages with `MADV_HUGEPAGE`. With `defrag=madvise` (the common default) the
kernel compacts memory inside the page fault. On this laptop, with no free 2 MB block, every request
falls back after the stall. `tools/perf/nemea_decompress_probe.py`, per row of about 6 MB, median:
tif1's path 21.8 ms (max 105), a plain anonymous mapping 3.1, pyarrow's codec 1.4, a reused buffer
1.4. 531 `compact_stall` and 0 `thp_fault_alloc` for 60 rows. It is 265 of the 583 ms of
`session.car_data` for 20 drivers. Find the buffer that is best when huge pages are free and not
worse than pyarrow when they are not: a plain allocation, a small pool of reused buffers (only where
no decoded frame keeps a view of the buffer: prove it), or huge pages only while they succeed.
Check pyarrow's pool too: it stalled 12-174 times (max 45-102 ms). numpy also advises arrays of 4 MB
and more. Give the numbers for both states: compaction in the way, and huge pages free (if you
cannot get that state without root, say so and use G1's numbers). Do not change process-wide settings
of other libraries. Scope: `cache.py` lines 200-520 (decompression).

**NM2. Loops over drivers read one row at a time.** After NM1, same worker. `[s.car_data[d] for d in
s.drivers]`: pandas 632-886 ms, polars 171, against 209 and 104 for `fetch_all_laps_telemetry()`. On
the second distinct driver, decompress the remaining rows in the existing pool. Pool only the
decompression (D4 rejected pooled decoding), no background read-ahead beside a loop (E5, E10 lost).
Scripts with one or two drivers must not be slower, and peak memory must not grow much. Scope:
`cache.get_driver_merged_frame` and its polars twin.

**NM3. A repeated `laps.pick_drivers(d).telemetry` rebuilds everything.** Pandas, 6 drivers: 243 then
134-221 ms on the second call; polars 12. Also `car_data[d]` builds what `.telemetry` builds again.
Try a bounded memo of the assembled channels that still returns independent frames, and a cheaper
join (`_join_lap_telemetry`, `frame_codec._gather_spans`, `_joined_pieces`). Scope:
`models.py::_telemetry_merged`, `_merged_from_driver_source`, `_joined_laps`, `_join_lap_telemetry`;
`frame_codec.py` merged decode.

**NM4. Pandas: the fastest lap of every driver.** `for d in s.drivers:
s.laps.pick_drivers(d).pick_fastest().get_car_data().add_distance()` is 287 ms, then 41. It is
probably the most common telemetry loop of all. `get_fastest_laps_tels(by_driver=True)` needs 50 for
the same laps. Find what the loop hydrates (whole drivers for one lap each?) and decode only what it
reads, without making a loop over all laps of a driver slower. Scope: `cache.py` lines 1480-1850 (the
lazy sources: `_load`, `frame`, `hydrate_lazy_sources`, `_materialize_telemetry`), `frame_codec.py`
group parts.

**NM5. The same loop on polars.** 126 ms, then 10; `get_fastest_laps_tels` 42. Scope: the polars side
of the lazy sources in `cache.py`, `PolarsLap` telemetry in `models_polars.py`.

**NM6. `tif1.utils`.** Importing it on a polars session loads pandas (490 ms under the profiler) for
`delta_time`, which then costs 14 ms per call against 1.3 on pandas. `to_datetime` costs 0.4 ms per
string, `to_timedelta` 10 us. Make the module pandas-free at import, give `delta_time` a polars-native
route with the same values, and parse the common date forms without pandas. Same results, types and
errors for every input form (compare a wide list with the control). Scope: `utils.py`.

**NM7. `session.event` on polars loads pandas (320 ms).** It returns the pandas `Event`. Prototype a
pandas-free event for polars sessions: `["EventName"]`, attributes, `get_session*`, `is_testing()`,
`keys()`, `get`, iteration, `repr`, equality. **Do not call this ready to ship: it changes the class
of a public value, so the owner decides.** Deliver the prototype, the gain, and a table of every use
that would behave differently. Scope: `core.py::Session.event` and `get_event`, `event_frames.py`.

**NM8. Polars `laps.to_pandas()` costs 345 / 38 ms for 1,128 laps** (the first call loads pandas).
Find what takes 38 ms and convert column by column with the same dtypes, index and class. Check
`to_pandas` of telemetry and results, and `core_utils/backend_conversion.py` in the other direction.
Scope: `to_pandas` in `models_polars.py`, `backend_conversion.py`.

**NM9. Pandas laps selections in a loop.** `[s.laps.pick_drivers(d).pick_fastest() for d in
s.drivers]` is 28 ms on every call (polars 6), `pick_teams` for 20 rows 14, `get_driver(d)` for all
drivers 14 / 6. Measure the ceiling first: how much is pandas' own `take`. Then look at one cached
driver-to-rows index per laps frame (it must notice changed data), fewer intermediate frames, and a
`pick_fastest` that reads two columns. Scope: `models.py` `pick_*` methods, `core.py::get_driver`.

**NM10. Cold loops over drivers.** Every flow above was measured warm. With an empty cache, trace the
requests of (a) the loop of NM4, (b) `car_data[d]` for all drivers, (c) one chart
(`plot_speed_traces`), (d) `get_circuit_info` and the standings: one wave per driver in a row? Files
fetched twice? Cut the waits. At most 5 interleaved pairs per final A/B, an empty cache per run in
your own folder, and say what else used the network. Scope: `core.py` lazy telemetry waves,
`core_utils/telemetry_stream.py`.

**NM11. Python 3.15 lazy imports.** `import pandas` is 300-350 of the ~500 ms of every warm pandas
script, and nothing in the earlier rounds could defer it. Python 3.15 has explicit lazy imports (PEP
810) and a process-wide mode. Read the final PEP and the 3.15 docs first. Measure, in a private 3.15
virtualenv (`$R/venv315`, check `df`, delete it at the end), what pandas, polars, numpy and tif1 cost
with it: tif1's own modules with lazy imports, and pandas imported while the mode is on for that one
import only. Report what breaks (pandas internals, threads, the mode leaking into user code). Ship
only what changes nothing for the user's own imports; a measured "no" is a good result. Scope:
`core_utils/lazy_import.py`, `core._load_pandas_models`.

**NM12. Two old bugs, not speed.** Both also fail on 0.11.3. (a) `pickle.dumps` of pandas `Laps`,
`Lap`, `Telemetry`, results and of any `Session` raises `TypeError` (`_thread.lock`,
`sqlite3.Connection`), so `multiprocessing` and `joblib` cannot take them. Drop the live objects
when pickling and reopen them on use; a lap in the other process must still reach its telemetry from
the cache. Check `copy.deepcopy` too. (b) `plotting.get_driver_color("VER", session=s)`,
`get_driver_style` and `get_team_color` raise `KeyError` on a polars session. Same answers as on
pandas, without loading pandas. Scope: `__getstate__`/`__reduce__` in `models.py`, `core.py`,
`cache.py` (new methods only), session lookups in `plotting.py`.

After NM1-NM4 land, the integrator re-measures the throttle, launch, downforce and comparison charts:
what is left there may be the same row read.

# Second wave: down to the floor (24 December 2026, 09:27 IST)

The floor of a script is what is left without tif1: start Python, import the dataframe library, read the
same bytes, decompress them (`tools/perf/nemea_floor.py`). Each worker takes one script, writes down the
floor, splits the gap into named parts with times that add up, and removes the parts that tif1 owns,
largest first. Stop when the remaining gap is under 3% of the wall or 5 ms, and list what is left and why
it cannot go. Earlier rounds already cut these paths: read `DO_NOT_RETRY.md` before each idea.

**NF1. Pandas: `get_session` + `laps` + `results`** against `import pandas`. Module bodies, probes, SQLite
open, laps decode, results build, garbage collection, exit. Scope: start-up paths in `core.py`,
`cache.py::_init_sqlite`, `core_utils/pandas_blocks.py`, `core_utils/ergast_results.py`.

**NF2. Polars: the same script** against `import polars`. Scope: import lines of `core.py`, `cache.py`,
`models_polars.py`, `events.py`; the polars results build.

**NF3. Pandas `fetch_all_laps_telemetry()`** against reading and decompressing the 20 rows. The 1,128
frame builds and the garbage collector are the likely gap. NM1 owns the decompression buffers. Scope:
`frame_codec.py` per-lap decode, `core.py` all-laps assembly.

**NF4. Polars `fetch_all_laps_telemetry()`**, the same. Scope: the polars tier read and per-lap split in
`cache.py` and `core.py` (M11's functions).

**NF5. One fastest lap with telemetry**, the most common script, both backends:
`laps.pick_drivers("VER").pick_fastest().get_telemetry()` after `get_session`. Split read, decompress,
decode, merge and lap join. NM4 and NM5 own the loop over drivers: change shared functions only if they
do not. Scope: `Lap.get_telemetry`, `merge_channels`, the lone-lap read.

**NF6. One chart from start to PNG** (`plot_speed_traces`, `plot_driver_laptimes`,
`plot_annotated_speed_trace`) against `import matplotlib.pyplot`, one empty figure and `savefig`. The
first chart costs 891 ms, the second call 46. Say how much is matplotlib's own import and font cache, and
cut only tif1's part. Scope: `charts/_common.py`, `plotting.py`, `assets.py`.

**NF7. The native ceiling.** How fast could `car_data[d]` and `fetch_all` be if one Rust call, with the
GIL released, did decompress + widen + per-lap split for a driver row? Prototype it in `native/`, build
it into your own folder (never into the shared interpreter), compare values bit for bit. The result is a
decision paper: gain, code size, what a release of `tif1-native` needs. macOS runners are gone, so also
say what happens to macOS users. Do not wire it into `src/` by default.

# Third wave: the largest gap left (24 December 2026, 11:17 IST)

`[s.car_data[d] for d in s.drivers]` is the script furthest from opening a session: 179 ms more on pandas and 173 on
polars before the round. NF7 showed that even a decoder that costs nothing leaves 91 (pandas) and 70 ms (polars):
Python objects, the lap join, SQLite. FL1 takes pandas, FL2 polars. Both start from the combined tree.

# NF6. One chart from start to PNG

## Hypothesis

A first chart (`plot_speed_traces`, `plot_annotated_speed_trace`, `plot_driver_laptimes`) costs more than
matplotlib alone needs. Find tif1's part between `import matplotlib.pyplot` + one empty figure + `savefig`
and the finished chart, and cut it.

## Floor

Sandbox, quiet, 10 rounds, 2025 round 4 race, warm offline cache, medians of the process wall in ms
(`nemea_chart_floor.py`):

| arm | `plot_speed_traces` | `plot_annotated_speed_trace` | `plot_driver_laptimes` |
| --- | --- | --- | --- |
| `mpl`: import pyplot, empty figure, `savefig` | 354 | 357 | 366 |
| `mpl_pandas`: the same + `import pandas` | 565 | 562 | 598 |
| `hand`: the finished chart drawn by hand from ready data (pixels equal to tif1's) | 634 | 641 | 626 |
| `hand_nogc`: `hand` without collections during imports, heap not frozen at exit | 620 | 638 | 625 |
| tif1, control | 499 | 512 | 508 |
| tif1, with this change | 496 | 502 | 499 |

A tif1 chart script is 118-135 ms faster than plain matplotlib and pandas drawing the same picture (`hand`),
because tif1 suspends the collector while it imports and freezes the heap at exit.

The fair floor is `hand_nogc` with the heap frozen at exit too. It was measured only in the second, noisier run:

| second run, wall in ms | `plot_speed_traces` | `plot_annotated_speed_trace` | `plot_driver_laptimes` |
| --- | --- | --- | --- |
| `mpl` | 452 | 453 | 465 |
| `mpl_pandas` | 693 | 664 | 722 |
| `hand_nogc`, heap frozen at exit | 591 | 556 | 611 |
| tif1, control | 600 | 618 | 562 |
| tif1, with this change | 571 | 604 | 626 |

The gap of tif1 to that floor is -20, +48 and +15 ms, with walls that move by more than 30 ms between equal
trees. The walls are too noisy to size the gap, so the split below does it.

### Where the time of the chart goes

Sandbox, `matplotlib.pyplot` and pandas already imported, medians of 7 fresh processes, ms. The
steps exclude each other; before rounding, the medians add up to the total within 1 ms.

| part | speed traces | annotated | lap times |
| --- | --- | --- | --- |
| tif1 modules (`tif1.core` 9, the rest 5) - before the call | 14 | 14 | 14 |
| session, drivers, laps, results, event | 13 | 11 | 14 |
| fastest laps, car data, distance | 8 | 8 | - |
| corners | - | 3 | - |
| cutoff and filters | - | - | 3 |
| theme, team names and colours | 1 | 1 | 1 |
| matplotlib: figure, artists | 9 | 12 | 16 |
| matplotlib: layout, draw, PNG | 95 | 110 | 98 |
| chart call in all (without the modules) | 128 | 144 | 131 |

The tree of this split still had the two chart changes that were dropped later (see "Tried and dropped"), which
touch only the lap time chart. tif1's own part is 31-37 ms with its modules. What is left and why: `tif1.core`
(9 ms) and the session tables belong to NF1, the lap telemetry to NF5. In the files of this task no step above 5 ms is left except the
matplotlib calls that make the picture.

matplotlib's import and font cache (laptop, not repeated on the sandbox): `import matplotlib.pyplot` about
500 ms, of which 3.6 ms reads the font cache. The very first run of a machine builds that cache: 1040-1310 ms.

## What changed

`src/tif1/charts/_common.py`

- `finalize_figure` passes `pil_kwargs={"compress_type": zlib.Z_RLE}` when Pillow writes a PNG
  (`_pillow_writes_png`). Pixels, mode and metadata stay the same, the file bytes change. Other formats and
  canvases with their own PNG writer (cairo) are untouched.

This is the only change in `src/`.

Tests: `tests/unit/test_nemea_nf6.py`. Tools: `tools/perf/nemea_chart_floor.py` (floor, hand-drawn twin, A/B),
`tools/perf/nemea_chart_parity.py` (all 23 charts of two trees). Their docstrings say how to run them.

## Measurements

### A/B on the sandbox (10 rounds, load 0.58, medians in ms, pairs won against the control)

`A/A` is a second copy of the control tree. "Chart call" is the time of the `plot_*` call in a fresh process.

The `plot_driver_laptimes` numbers of both runs include the cutoff and tick changes that were dropped later.
The other two charts do not use that code, so their numbers are those of the final tree.

| script | | control | A/A | this change |
| --- | --- | --- | --- | --- |
| `plot_speed_traces` | chart call | 141.9 | 141.8 (6/10) | **132.5 (10/10)** |
| | wall | 499.2 | 507.8 (4) | 495.8 (5) |
| `plot_annotated_speed_trace` | chart call | 149.4 | 149.6 (4) | **141.3 (10/10)** |
| | wall | 512.3 | 498.0 (8) | 502.0 (8) |
| `plot_driver_laptimes` | chart call | 143.3 | 144.3 (2) | **132.9 (9/10)** |
| | wall | 507.8 | 517.7 (4) | 499.2 (6) |

Second run, the same change against the control (10 rounds, less quiet: load 2.4). `no PNG` is this change without
the PNG setting:

| script | | control | no PNG | this change |
| --- | --- | --- | --- | --- |
| `plot_speed_traces` | chart call | 159.8 | 165.7 (6/10) | 145.6 (9/10) |
| | wall | 599.5 | 635.4 (5) | 571.0 (7) |
| `plot_annotated_speed_trace` | chart call | 174.3 | 170.4 (8) | 160.6 (9/10) |
| | wall | 617.8 | 621.4 (6) | 603.9 (7) |
| `plot_driver_laptimes` | chart call | 157.3 | 157.6 (4) | 148.7 (7/10) |
| | wall | 562.0 | 606.9 (3) | 626.0 (3) |

Without the PNG setting no chart gains: the tree with only the cutoff and tick changes is even with the
control on the chart that uses them.

In the first run the chart call is 5-7% shorter and the A/A copy moves it by 1 ms at most. The wall of the
process shows no clear gain: the A/A copy moves it by 9-14 ms, as much as the change does, and in the second run
`plot_driver_laptimes` lost 7 of 10 pairs on the wall while its chart call won 7.

### PNG encoder settings (sandbox, Pillow alone, best of 2-4)

| chart | size in pixels | default | Z_RLE | file, default -> Z_RLE |
| --- | --- | --- | --- | --- |
| `plot_speed_traces` | 1783 x 889 | 38 ms | 27 ms | 163 -> 177 KB |
| `plot_annotated_speed_trace` | 1783 x 889 | 36 | 27 | 126 -> 167 |
| `plot_driver_laptimes` | 1483 x 1183 | 37 | 27 | 96 -> 94 |
| `plot_track_speed_map` | 2447 x 2955 | 156 | 119 | 270 -> 261 |
| `plot_telemetry_comparison` | 4770 x 3597 | 343 | 254 | 638 -> 649 |
| `plot_gg_diagram` | 3569 x 2600 | 285 | 172 | 1189 -> 1573 |
| `plot_race_launch_ratings` | 6000 x 6000 | 1007 | 622 | 4063 -> 4060 |
| one figure of each chart that draws a race (22) | | 3704 | 2573 | 9837 -> 10460 |

`compress_level` 1 and 3 are as fast as Z_RLE, but the 22 files grow by 32-35% instead of 6%. Level 4
saves only 9% of the time. Every saved chart gains, also the second one of a process.

File size over 77 drawn figures: +7% in all, from x0.96 (track maps) to x1.53 (`plot_tire_degradation` of
2010, 128 -> 195 KB). Largest growth in KB: the G-G diagram, 1189 -> 1573.

### Parity and tests

- Figures: `nemea_chart_parity.py`, 23 charts x 5 sessions + 5 variants of `plot_driver_laptimes` = 115 cases,
  on the tree that still had the dropped changes:
  **0 differ** (artists, limits, ticks, legend, Agg pixels, PNG pixels, mode, metadata, warnings). 77 cases
  draw; 38 raise the same error in both trees (no telemetry in the cache for that session).
- `delphi_parity.py --lib pandas`: 0 of 133 surfaces differ (laptop, before the laptop stop).
- Final tree, sandbox: `test_nemea_nf6`, `test_mycenae_m3`, `test_chart_scatter_parity`, `test_charts`,
  `test_real_data_regressions`, `test_chart_import_contracts`: 344 passed. `ruff check` (src, tests, tools),
  `ruff format` and `ty check src/tif1`: clean.
- Final tree, sandbox: the three charts of this task again with `nemea_chart_parity.py`: 0 of 20 cases differ
  (15 drawn, 5 raise the same error in both trees).

### Tried and dropped

- `finishing_order` from the driver rows instead of the `drivers_df` frame, and no second driver lookup in
  `plot_driver_laptimes` (so no `results` build). On the laptop the steps shrink by 15-20 ms, but the cost moves:
  the next step that needs a string column pays it. On the sandbox the chart call gains 1.6 and 3.0 ms
  (132.5 -> 130.9, 132.9 -> 129.9). Below 5 ms, and it would tie the charts to a private `Session` method.
- `apply_laptime_cutoff` with NumPy instead of one frame per driver, and one tick instead of all for the label
  check of `_scatter_by_compound`. On the laptop the steps shrink (cutoff 8.1 -> 1.4 ms, scatter 23.2 -> 11.8),
  but the chart call does not: without the PNG setting `plot_driver_laptimes` takes 157.6 ms against 157.3
  (4 of 10 pairs), and in the first run it gains 10 ms where `plot_speed_traces` gains 9 from the PNG setting
  alone. Taken out with their tests. A 24-pair run to confirm it never got a turn on the sandbox and was cancelled.
- Garbage collection in a chart script is 4 ms in all (laptop). Nothing to do.

## Verdict

**SHIP, small: the PNG setting only.** The chart call of a first chart is 8-10 ms (5-7%) shorter in the first run
and 9-14 ms (5-9%) in the noisier second one; it wins 29 of 30 and 25 of 30 pairs. The wall of the whole
script is not measurably better at 150 dpi. At 300 dpi the encoder alone saves 37-113 ms per saved chart in
the table above, and 385 ms for `plot_race_launch_ratings`. The price is PNG files that are 6-7% larger on
average. If larger files are not wanted, reject the change: nothing else in it is faster.

## Changelog text

- Charts saved as PNG are written about 30% faster (10 ms at 150 dpi, 40-110 ms at 300 dpi,
  385 ms for `plot_race_launch_ratings`). The pixels are the same; the files are 6-7% larger on average (between
  4% smaller and 53% larger).

## Notes for the integrator

- **For NF1, NF5 and NM1:** on the laptop the first pandas string column of a process costs 5-80 ms. It is
  not tif1 and not the imports: pyarrow's mimalloc pool maps 1 GB with `MADV_HUGEPAGE`, and the first page
  fault runs memory compaction (`compact_stall` +6 to +10, all system time). On healthy memory it is about 4 ms.
  Any step that builds the first string column seems slow there. Only allocator settings of the process would
  avoid it, and tif1 must not change those.
- The brief's offline cache has no `corners.json`, so `plot_annotated_speed_trace` drew no corners there.
  `nemea_chart_floor.py --seed-corners` adds 15 made-up corners to a cache copy.
- Overlap: none known. NM12 edits `plotting.py`, which this change leaves alone.
- Not run: the whole unit suite, the property suite, the perf gate, polars parity (charts always load pandas).

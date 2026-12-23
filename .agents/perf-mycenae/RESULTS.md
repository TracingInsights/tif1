# Mycenae round: results

23 December 2026. Control: 9cf7edb (PR #127 before its last fix; ea5b332 changes only cold
Ergast requests). Each number is the worker's own interleaved A/B in fresh processes, control
to candidate, medians in ms, unless the last section says otherwise. Ship rule: at least 6 of 8
pairs won and the same answers.

| # | Idea | Verdict | Main result |
| --- | --- | --- | --- |
| M1 | race launch chart | ship | first call 2828 -> 353, wall 6628 -> 1848, 8/8 |
| M2 | bar and comparison charts | ship | first calls 562 -> 123, 711 -> 269, 348 -> 245, 247 -> 207, 8/8 |
| M3 | lap-time distribution and heatmap | ship | wall 2713 -> 1242 and 2042 -> 1249, 8/8 |
| M4 | G-G diagram, lazy `tif1.charts` | ship | G-G wall 1448 -> 1222 (7/8); package import 716 -> 15 |
| M5 | Ergast on polars without pandas | ship | five queries, wall 996 -> 294, 140 -> 57 MB, 8/8 |
| M6 | Ergast frame build | ship, phase only | season 42 -> 27; no wall win |
| M7 | polars laps from payloads | ship, phase only | 30.5 -> 22.1, 8/8; no wall win |
| M8 | polars track status and weather | ship (its report: partial) | about 75 -> under 1; `lap_methods` wall was slower alone |
| M9 | resampling on a reference clock | ship | pandas 8.3 -> 1.9, polars first call 53 -> 3.3 |
| M10 | `iterlaps` | polars only | 51 -> 23 (7/8), notebook wall 415 -> 401 (7/8) |
| M11 | polars read of all drivers | ship | 117 -> 83, wall 348 -> 312, 8/8 |
| M12 | cold polars telemetry | writer half | wall 1330 -> 1078 (8/8), two waves 1488 -> 1375 (7/8) |
| M13 | first calls after `load()`, pandas | reject | no source change |
| M14 | large cache | reject | no source change |
| M15 | `get_fastest_laps_tels` | ship | polars walls 474 -> 381 and 478 -> 334, 8/8; pandas phases only |
| M16 | memory | left out by the integrator | saves page-cache pages, not time; clashes with M11 |
| M17 | several processes on one cache | ship | reliability: write lock held 0.5 s instead of until exit |
| M18 | async calls | partial | polars `get_fastest_lap_tel_async` 137 -> 12, wall 404 -> 251, 8/8 |
| M19 | newest dependencies | ship, no speed win | polars `get_session` about 2% slower (126 -> 129) |
| M20 | weather and race-control tables | reject | no source change |

`INTEGRATION.md` holds the decisions, every review finding and how it was handled.

Also fixed: `plot_laptimes_distribution` raised `ValueError` when a plotted lap was on another compound
than soft, medium and hard (the control does too). It lists every compound of the race now, as
seaborn draws them with that hue order.

The violins of that chart are now full width and see-through (owner's decision), so its figures differ
from the control on purpose. The parity result of 50 equal figures is from before this change.

The gate's pandas `results` phase varies: 11.9-13.1 ms on the control and 13.6-16.3 here in five gate
runs, once over its 15.7 ms limit. Timed directly (24 rounds): control 18.1 ms, same source 17.0,
this tree 17.2. No regression.

## Combined tree

Measured on 23 December 2026, 20:36-20:41 IST: `tools/perf/mycenae_combined.sh`, 8 interleaved
pairs per script, fresh processes, old package versions in both arms, so only tif1's code differs.

| Script (`mycenae_survey.py` flow) | pandas wall | pairs | polars wall | pairs |
| --- | --- | --- | --- | --- |
| `charts` | 13491 -> 5601 | 8/8 | - | - |
| `lap_methods` | 740 -> 610 | 8/8 | 495 -> 291 | 8/8 |
| `tel_methods` | 594 -> 561 | 5/8 | 395 -> 248 | 8/8 |
| `ergast` | 593 -> 580 | 5/8 | 940 -> 257 | 8/8 |
| `multi` | 745 -> 793 | 4/8 | 441 -> 378 | 8/8 |
| `driver_api` | 485 -> 503 | 3/8 | 249 -> 239 | 6/8 |
| `circuit` | 479 -> 504 | 3/8 | 294 -> 290 | 4/8 |
| `session_props` | 491 -> 501 | 3/8 | 630 -> 639 | 4/8 |

M8's `lap_methods` regression is gone with M15. The pandas scripts this round does
not target won 13 of 32 pairs, and 18 of 48 in a 24-pair repeat of two of them (482 -> 492,
489 -> 494). A start-up test with an A/A arm (`tools/perf/mycenae_startup_cpu.py`, 24 rounds:
import, `get_session`, `laps`) shows no cost: wall 439.6 (control), 438.2 (same source, other
folder), 437.8 (this tree, 12/24); CPU 3425, 3437, 3449 ms, inside the spread of the A/A arm.

Parity against the control: 0 of 133 pandas and 0 of 131 polars surfaces, 339 and 1012 Ergast
answers, 162 resampling cases, 98 fastest-lap and 56 async surfaces per backend: no difference.

Rows of the new polars writer (M12): 40 rewritten rows, 0 differ from pyarrow's; 0 of 131
surfaces differ on a cache that holds only such rows. `fetch_all_laps_telemetry()` with polars,
12 interleaved rounds (`tools/perf/mycenae_all_tel_rows_ab.py`): control 152.1 ms, this tree on
its own rows 88.4 (12/12), on rows of an earlier release 83.3 (11/12); process wall 388.5 ->
330.7 (11/12) and 312.1 (12/12).

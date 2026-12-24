# NM3: a repeated `laps.pick_drivers(d).telemetry` rebuilds everything (pandas)

## Hypothesis

Every `pick_drivers(d)` is a new laps slice, so the memo on the slice never answers the next one. Each
request reads the driver's row from SQLite, decompresses, decodes, gathers and joins it. `car_data[d]` builds
the same frame once more. A bounded memo of the assembled frame, or a cheaper join, should cut the repeat.

What the split showed (6 drivers, 2025 Bahrain race, laptop, `nemea_nm3_phases.py`): a repeat was 84-107 ms.
The row read, decode and gather were 57-76, the lap selection 11-14 (NM9), the join 6.5.

## What changed

`models.py::_merged_from_driver_source`, 10 lines. After `load()` the session has a lazy source per driver.

- First request for a driver: as before. The row is decoded for this frame alone and nothing is held.
- Second request: the row is read and held through that source (the path of Delphi D8).
- Later requests, for any laps of the driver: a gather from the held row. No SQLite, decompression or decode.

`car_data[d]` counts as a request. Every frame owns its rows, as before. A session without `load()` has no
source and does not change. Polars does not change. The session gets one new attribute, a set of driver codes.

## Measurements

Sandbox (4 cores), fresh processes, warm cache, offline, 8 interleaved pairs, control `control_nohuge`.
Medians in ms. Flows: `tools/perf/nemea_nm3_flows.py`. File: `NM3_held_row_ab.json`.

| Step | control | candidate | pairs won |
| --- | --- | --- | --- |
| 6 drivers, first request | 60.4 | 55.7 | 5 |
| 6 drivers, second | 54.9 | 59.4 | **1** |
| 6 drivers, third | 58.2 | 19.5 | 8 |
| 6 drivers, wall | 423.1 | 393.8 | 7 |
| 20 drivers, first | 169.7 | 154.1 | 6 |
| 20 drivers, second | 169.9 | 173.8 | 3 |
| 20 drivers, third | 166.9 | 56.9 | 8 |
| 20 drivers, wall | 746.5 | 626.8 | 8 |
| 1 driver, second | 8.4 | 10.1 | **0** |
| 1 driver, third | 9.2 | 4.0 | 8 |
| 1 driver, wall | 279.0 | 282.1 | 3 |
| `car_data[d]`, then `.telemetry` (6 drivers) | 54.5 | 56.2 | 4 |
| the same, `.telemetry` once more | 46.0 | 18.5 | 8 |
| the same, wall | 407.6 | 376.4 | 7 |
| ten different 10-lap selections of one driver | 79.5 | 31.7 | 8 |
| the same, wall | 328.3 | 279.0 | 8 |
| rows already held by lap reads, first / second | 35.2 / 32.5 | 35.5 / 27.8 | 4 / 6 |

Memory, RSS at the end in MB: 6 drivers 168 -> 250, 20 drivers 223 -> 450, 1 driver 151 -> 168. That is
about 11-17 per driver asked for twice. Sessions that read single laps of three drivers hold every row
already (382 in the control).

A/A (control against itself, `NM3_aa.json`): 6 drivers, second request 56.0 / 57.8 (4 of 8), wall 442.7 /
467.0 (3 of 8). So small wall differences here mean nothing, but 1 of 8 and 0 of 8 on the second request do.

Checks on the sandbox:

- `nemea_nm3_parity.py`: 0 of 1688 surfaces differ (race and qualifying, whole drivers, subsets, laps out of
  order, one lap, edited lap starts, `car_data` before and after; three reads each, edited in between).
- `delphi_parity.py`, pandas: 0 of 133 differ.
- 1570 tests pass, 6 skipped: every unit file that uses `car_data`, `.telemetry` or the merged frame, plus
  `test_models_module.py`, `test_frame_narrow.py` and the new `test_nemea_nm3.py`. `ruff` and `ty` are clean.

## Rejected on the way

**A session memo of the assembled frame, handed out as shallow copies.** It was much faster and it is not
safe. Sandbox, 8 pairs (`NM3_shared_memo_ab.json`): third request 53.0 -> 7.3 (8 of 8), `car_data` then
`.telemetry` 50.0 -> 9.1 (8 of 8). But copy-on-write only guards writes through pandas:

- `tel["nGear"].to_numpy()` and `.values` are writable on the `Int64` columns (`nGear`, `DRS`, `LapNumber`).
  A write reached the kept frame, and so every later `.telemetry` of the driver.
- `.array` did the same on every float, bool, time and `Int64` column.
- The control has no such leak. `.loc`, `.iloc`, column and `inplace` edits did not leak.
- With rows already held, the second request was slower: 24.8 -> 30.5 (0 of 8).

Copying the ~6 MB on every request should cost about what the gather from a held row costs (an estimate, not
measured), so I used the held row instead.

**The same memo keeping every frame.** Also slower for a script that reads each selection once, because
memory that is held cannot be reused (laptop, `NM3_keep_all_laptop_*.json`): 6 drivers 117 -> 143 (2 of 8), ten lap
selections 96 -> 126 (0 of 8).

**A cheaper join or gather.** Best of 7 in process, sum of 6 drivers, sandbox: gather 4.3 ms, join 1.6. Half
of both would save 3 ms of a ~420 ms wall. Under the 3% / 5 ms limit, so I did not try it.

**Polars.** The repeat costs 6 ms for 6 drivers and 18 for 20 (one sandbox run). No change.

## Verdict

PARTIAL. The survey's own case, the second request, does **not** get faster. It costs 0.2-1.7 ms more per
driver, once. The same is true for `car_data[d]` and then `.telemetry`, which the hypothesis also names (54.5
-> 56.2). I had set "second request no worse than A/A" as a condition before the run, and it is missed.
The gain starts at the third request (-57% to -66%, 8 of 8) and for several lap selections of one driver
(-60%, wall -15%, 8 of 8). Under rule 3 of the brief that is a win: the walls are better or within the A/A noise.
The change is in the tree.

Recommendation: merge it after NM1, NM2 and NM4 only if the third request (`few`) and `subsets` still win on
the combined tree. Otherwise drop it. The held memory is bounded by the number of drivers, and a script that
reads one lap of every driver already holds the same rows. That last point ends when NM4 is merged.

## Changelog text

- `laps.pick_drivers(d).telemetry` is faster from the third request for a driver after `load()`, also for
  different laps of the driver (pandas, about 55 -> 20 ms for six drivers). The session then holds that
  driver's data in memory (about 11-17 MB per race driver).

## Notes for the integrator

- Overlap: NM2 (`get_driver_merged_frame`) and NM4 (`LazyDriverFrameSource`). If NM2 or NM4 holds rows
  earlier, this change may do nothing: measure it again on the combined tree. NM1 makes the row read
  cheaper, which also makes the gain smaller.
- NM12: the new attribute `Session._merged_drivers_asked` is a plain set of strings and pickles.
- The `_HUGE_PAGE_ROWS` line in `cache.py` is from the control, not from me.
- `DO_NOT_RETRY.md`: "a session memo of assembled pandas frames handed out as shallow copies (NM3):
  `to_numpy()` on `Int64` columns and `.array` write through to the kept frame".
- Existing frames have the same weakness: `add_distance()` returns a shallow copy (`_owned_copy`), so an array
  write to its `nGear` should reach the source frame. I read this in the code and did not test it.
- New tools: `tools/perf/nemea_nm3_flows.py` (flows), `_phases.py`, `_gather.py`, `_parity.py`. Each docstring
  says how to run it. For `tools/perf/README.md`: "`nemea_nm3_*.py`: flows, time split, gather probe and
  parity of repeated driver telemetry; the report is `.agents/perf-nemea/NM3.md`".
- Not run: the whole unit suite, the property suite, integration tests, the perf gate, polars parity (no polars code
  changed), Python 3.11-3.15 other than 3.13.
- The 90 minutes were exceeded by about 10. The laptop queue and the move to the sandbox cancelled runs twice.

## Answers to the review (24 December 2026)

There was nothing to fix. The code did not change after the review.

- Held rows have no bound except the number of drivers. True. I did not add a smaller one: a bound of six
  rows (about 80 MB) gives the 20-driver loop nothing, so it is a choice between memory and that loop. If the
  memory matters more, add the bound and measure `grid` and `few` again.
- With NM4 merged, single lap reads no longer hold the row, so the memory of NM3 is then new memory. Agreed.
  The sentence in Measurements (382 MB) is true for this tree only. Measure NM3 and NM4 together.
- The older fault (`iloc` on a lap frame reaches the driver's telemetry) is in the control too and outside this
  change. I did not touch it. It needs its own ticket.

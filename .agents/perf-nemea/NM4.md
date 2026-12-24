# NM4: pandas, the fastest lap of every driver

## Hypothesis

The loop reads one lap of each driver. After `load()` it reads, decompresses and
decodes the whole frame-tier row of all 20 drivers for that. Read only the lap.

A row is one lz4 frame that holds the columns of all laps, so one lap cannot be
decompressed alone. The cached payload of the lap can be read alone. Frames of
the 20 laps (laptop, 3 runs per arm): 156-175 ms from the rows, 46-48 ms from
the payloads. The selection of the laps is another 35 ms there. That is NM9.

`nemea_floor.py` measures the loop without `load()`. That path already used the
payloads, so its 42 ms do not show this gap.

## What changed

`cache.py`, `SessionMemo` only:

- `_lone_lap_frame` (new), called by `_materialize_telemetry`: the first lap a
  script reads of a driver is built from its cached payload. The row answers as
  before in these cases: a row of the session was already read; it is the
  driver's second lap; it is the first lap the row stores (a loop over all laps
  starts there); no payload is cached; the lap has no clock.
- The arrays of the payload are copied first. Without the copy, an edit of
  `nGear` in the lap frame changed the cached payload. A test covers it.
- `lap_clock` (new, None by default): lets the build add `Date` and
  `SessionTime` itself. Nothing sets it in this tree. See the next section.

## One line needed in `core.py`

`core.py` is outside my scope, so I did not edit it. The line is in
`NM4_lines.patch`, after `self._memo.frame_adopter = ...`:

```python
        self._memo.lap_clock = self._lap_clock
```

Without it the two clock columns are inserted into the finished frame. That
costs about 1 ms more per lap, and `add_distance` is slower too (laptop: 14 ms
instead of 8 for 20 laps). The qualifying gain needs this line.

## Measurements

Control: `control_nohuge`. Medians in ms, fresh processes, 8 interleaved pairs.
Sandbox: 4 cores. Its load before most timings was 1.4 to 2.5, above the limit
of 1 in the brief, so small differences there mean nothing. "Line" is this tree
plus the line above.

| Where, arm | Step | control | candidate | pairs won |
| --- | --- | --- | --- | --- |
| sandbox, line | race, fastest lap of all drivers | 103.7 | 68.2 | 8 |
| sandbox, line | the same, wall | 365.1 | 322.4 | 7 |
| sandbox, line | the same, peak RSS (MB) | 391 | 157 | 8 |
| sandbox, line | qualifying, fastest lap of all drivers | 58.0 | 46.6 | 7 |
| sandbox, line | the same, wall | 304.0 | 285.0 | 8 |
| sandbox, line | one driver, fastest lap | 12.3 | 5.2 | 8 |
| sandbox, line | two drivers, fastest laps | 23.2 | 8.1 | 8 |
| sandbox, tree | race, fastest lap of all drivers | 123.8 | 80.9 | 8 |
| sandbox, tree | the same, wall | 415.6 | 345.1 | 7 |
| sandbox, tree | qualifying, fastest lap of all drivers | 82.2 | 80.8 | 5 |
| laptop, tree (1) | race, fastest lap of all drivers | 237.3 | 158.3 | 8 |
| laptop, tree (1) | the same, wall | 781.9 | 639.2 | 8 |

(1) Before the array copy was added. The flow selects each lap twice.

The walls of one and two drivers won only 5 of 8 pairs. I claim no wall gain there.

What gets slower (sandbox, line arm). A script that goes back to the same
drivers for other laps pays the payloads and then the rows:

| Script | control | candidate | pairs won |
| --- | --- | --- | --- |
| fastest lap of all drivers, then lap 10 of each | 94.2 | 116.5 | 0 |
| fastest lap of all drivers, then every lap | 109.8 | 132.2 | 0 |
| fastest lap of VER, then a loop over all VER laps | 15.4 | 17.2 | 1 |
| fastest lap of VER, then `pick_drivers("VER").telemetry` | 18.2 | 17.3 | 6 |

Loops that start over the laps are not slower. The counters of
`nemea_nm4_flows.py` show the same tier reads as the control (0 payloads, 20
rows, or 1 row for one driver):

| Loop | control | candidate | pairs won |
| --- | --- | --- | --- |
| all quick laps (16 pairs) | 69.2 | 68.5 | 10 of 16 |
| every lap of the race | 95.8 | 75.8 | 5 |
| every lap of VER | 14.2 | 12.9 | 5 |

The 20 ms of the second row are noise: both arms do the same work. In the A/A
arm the control against itself gave 91.8 and 100.6 for the quick laps, and 90.7
and 97.8 for qualifying.

Earlier runs seemed to show a slower quick-laps loop (laptop 183 to 199 ms, 2 of
8). I added a hook in `iterlaps` for it. The counters showed the loop never took
the new path, so that was noise and I removed the hook.

A loop over filtered laps that does not start at a driver's first stored lap
builds one payload lap before the rows, once per session. I did not time it.

## Checks

All on the sandbox, on the final code, for the tree and for the tree plus the line
unless noted:

- `nemea_nm4_parity.py`: 0 of 1405 laps differ (race and qualifying, every
  driver): values, dtypes, array classes, column order, index, frame class,
  driver, session. The payload path served all of them.
- `delphi_parity.py`: 0 of 133 pandas surfaces differ. Polars: 0 of 131, run just
  before I removed the hook. The new code only runs for pandas rows.
- `tests/unit/test_nemea_nm4.py` and 15 related files: 661 passed on the tree.
  With the line: 660 passed, 1 failed,
  `test_naxos_n10_gc_promote.py::test_a_process_that_froze_objects_keeps_them_frozen`.
  It did not fail again: 12 runs of that file on the control, the tree and the
  line arm all passed, and the arm had passed it before. The test does not use
  the changed code and depends on when automatic collections run. I did not see
  it fail on the control, so I cannot prove that it is an old flaky test.
- 21 more files (core, contracts, polars): 1302 passed and 5 skipped with the 16
  files above, on both arms, just before I removed the hook.
- `ruff check`, `ruff format --check` and `ty`: clean.

## Verdict

SHIP, with the line in `core.py`. The race loop is 34% faster (8 of 8), its wall
12% (7 of 8), and it needs 234 MB less. Qualifying is 20% faster (7 of 8). The
cost is about 22 ms for a script that later reads other laps of all drivers. If
that is not acceptable, reject: every lone-lap rule has this cost.

## Changelog text

- pandas: reading one lap of each driver after `load()` (for example the fastest
  lap of every driver) builds these laps from their cached payloads instead of
  reading every driver's full row. The loop is about a third faster and uses
  about 230 MB less memory for a race.

## Notes for the integrator

- Apply `NM4_lines.patch` (`patch -p1 < .agents/perf-nemea/NM4_lines.patch`).
- The huge-page line in `cache.py` is not part of this change.
- NM1 makes the rows cheaper to read, so this gain gets smaller with it. Measure
  the two together. I did not.
- NM3: after a lone lap the driver's row is not held, so each
  `pick_drivers(d).telemetry` reads the row again, as without a lone lap.
- One batch of my sandbox runs was cancelled and one A/A run was lost. The
  survey A/B (`driver_loop`, `lap_tel_loop`, `practice_tel`) never ran.
- Not run: the full unit suite, the property suite, the perf gate.
- Scripts: `tools/perf/nemea_nm4_flows.py`, `tools/perf/nemea_nm4_parity.py`.
  Usage is in their docstrings.

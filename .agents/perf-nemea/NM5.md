# NM5: the fastest lap of every driver on polars

## 1. Hypothesis

After a warm `load()`, `for d in s.drivers: s.laps.pick_drivers(d).pick_fastest().get_car_data()`
reads whole drivers for one lap each. The profile confirms it. The first two drivers read their
Arrow IPC row alone (about 18 ms each). The third reads the other 18 rows in one pooled batch
(about 85 ms). That is 1128 laps decoded for 20.

A lap read without `load()` already avoids this. `Session._get_telemetry_df_for_ref` builds a
driver's first lone lap from its cached payload (Pergamon P6, `single_lap_drivers`). After
`load()` the rule never applied, because `_ensure_lazy_telemetry` runs before it and reads the row.
One lap from its payload costs about 2.5 ms.

## 2. What changed

`src/tif1/models_polars.py` only:

- `_holds_lone_lap` (new), called by `PolarsLap.telemetry` while drivers are pending. A pending
  driver's first lone lap is built from its cached payload and memoized. The rule holds once per
  driver, so its second lap reads the row.
- It leaves the lap to the lazy waves, as before, when: the cache does not serve the session (cold,
  ultra-cold), an `iterlaps()` walk holds two or more laps of the driver, or no readable payload is
  cached.
- A walk with one lap per driver (`get_fastest_laps().iterlaps()`) also takes the payloads.
- `_LONE_LAPS_BEFORE_BATCH = 3`: from the third lone driver on, the next row read takes every pending
  row at once. Before this change the third driver started that batch. Without this rule a script
  that came back for more laps read two lone rows first (about 18 ms each); a test pins the read order.
  In separate runs the loss of "loop, then `laps.telemetry`" went from 80 to 37 ms and of "loop, then a
  second lap" from 43 to 35 ms. The size of that gain is uncertain (see the A/A arm).

`cache.py` did not change. New files: `tests/unit/test_nemea_nm5.py` (13 cases),
`tools/perf/nemea_nm5_probe.py` (the shapes below, a survey for `mycenae_ab.py`),
`tools/perf/nemea_nm5_parity.py` (payload frame against tier frame for every lap).

## 3. Measurements

Warm cache, offline, fresh processes, 8 interleaved pairs, medians in ms, no run paused. Other
work ran on the laptop (load 10-14). R is the 2025 Bahrain race, Q its qualifying.

### Shapes that win (`NM5_ab_shapes.json`)

| shape | step | control | candidate | pairs won |
| :--- | :--- | ---: | ---: | :--- |
| fastest lap of every driver, R | loop | 129.0 | 60.8 (-53%) | 8/8 |
| | process wall | 388.2 | 292.3 (-25%) | 8/8 |
| | peak RSS, MB | 355 | 83 | 8/8 |
| the same, Q | loop | 86.8 | 61.9 (-29%) | 7/8 |
| | process wall | 351.3 | 331.9 (-6%) | 6/8 |
| | peak RSS, MB | 209 | 80 | 8/8 |
| `get_fastest_laps().iterlaps()`, R | loop | 98.1 | 55.6 (-43%) | 8/8 |
| | process wall | 344.6 | 284.7 (-17%) | 8/8 |
| one driver, R | access | 32.2 | 7.5 | 8/8 |
| | process wall | 361.0 | 358.0 | 6/8 |
| two drivers, R | access | 45.2 | 8.0 | 8/8 |
| | process wall | 323.4 | 222.0 | 6/8 |

The walls of the one- and two-driver runs were noisy. An earlier run of the same shapes, before the
batch rule (which does not touch them), gave walls of 229 to 209 (8/8) and 240 to 220 (7/8). `NM5_ab_shapes.json` was overwritten, so that
run is no longer in a file.

With numpy or pyarrow imported first (`NM5_ab_preloaded.json`, before the batch rule, which this
shape does not reach): R loop 133 to 59 and 181 to 57 (8/8 each), Q 77 to 62 and 100 to 57 (8/8 each).

### Shapes that lose

A script that reads the fastest laps and then the other laps pays for the payloads and for the rows
(`NM5_ab_then_R.json`, `NM5_ab_then_Q.json`). "Total" is loop plus next step.

| shape | total, control | total, candidate | wall, control | wall, candidate | walls won |
| :--- | ---: | ---: | ---: | ---: | :--- |
| loop, then a second lap of every driver, R | 129.6 | 164.1 (+35) | 397.2 | 463.4 | 2/8 |
| loop, then `laps.telemetry` of every driver, R | 168.0 | 204.9 (+37) | 448.2 | 484.6 | 3/8 |
| loop, then `fetch_all_laps_telemetry()`, R | 131.6 | 154.3 (+23) | 426.0 | 442.9 | 1/8 |
| loop, then a second lap of every driver, Q | 92.8 | 119.0 (+26) | 326.3 | 358.7 | 1/8 |
| loop, then `laps.telemetry` of every driver, Q | 103.0 | 127.8 (+25) | 352.0 | 372.6 | 1/8 |
| loop, then `fetch_all_laps_telemetry()`, Q | 81.1 | 113.2 (+32) | 337.8 | 370.9 | 2/8 |
| every lap of one driver, by `pick_laps(n)`, R | 31.2 | 34.6 (+3) | 266.3 | 284.1 | 5/8 |

An `iterlaps()` loop over a driver's laps takes the same path as before.

### Noise and the survey flows

A/A arm, the control against a copy of itself (`NM5_aa.json`). The second arm ran the same code:

| shape | step | control | copy | pairs won |
| :--- | :--- | ---: | ---: | :--- |
| loop, R | loop | 122.2 | 151.8 (+24%) | 2/8 |
| | process wall | 419.2 | 488.5 (+17%) | 3/8 |
| loop, Q | loop | 79.8 | 86.3 (+8%) | 3/8 |
| | process wall | 332.4 | 343.0 (+3%) | 4/8 |
| loop, then `fetch_all`, R | total | 144.7 | 152.4 (+5%) | 4/8 |
| | process wall | 438.4 | 417.0 (-5%) | 6/8 |

So a median can move by a quarter here, but the copy never won or lost all pairs in a loop step.
The race loop step won 8 of 8 pairs in each of its runs and halved. Peak RSS barely varies (355
against 355), so that result is firm. The qualifying wall (-6%, 6/8) is inside the noise. Its loop step is
not: 7/8, and 8/8 in the run before the batch rule. The sizes of the losses are rough, their direction is
not (0 of 8 pairs in five of the six "total" rows, 3/8 in the other).

`nemea_survey.py` flows (`NM5_flows_polars.json`), same loaded period:

| flow | step | control | candidate | pairs won |
| :--- | :--- | ---: | ---: | :--- |
| `driver_loop` | fastest car data, every driver | 158.5 | 80.5 (-49%) | 8/8 |
| | process wall | 465.2 | 403.6 (-13%) | 4/8 (`get_session`: 145 to 178) |
| | peak RSS, MB | 357 | 84 | 8/8 |
| `lap_tel_loop` | every lap of VER | 21.9 | 21.1 | 2/8 |
| | process wall | 328.8 | 313.9 | 5/8 |
| `car_data_all` | `car_data`, every driver | 159.0 | 190.9 | 3/8 |
| | process wall | 496.1 | 488.5 | 3/8 |

`lap_tel_loop` and `car_data_all` do not reach the new read, or only for one lap. They are here as a
regression check, and their differences are the size of the A/A ones.

### Checks

- Every cached lap of R and Q (1405), payload frame against tier frame: 0 differ in class, schema,
  column order, chunks, nulls, values, session or driver. The same with numpy imported first and
  with pyarrow imported first. No run gained numpy, pyarrow or pandas.
- `naxos_n2_load_parity.py`, which calls `load()`: 0 of 3562 surfaces differ.
- `delphi_parity.py`, polars: 0 of 131 differ. It never calls `load()`, so it does not cover this path.
- Tests: 660 passed (`test_nemea_nm5`, `test_naxos_n2_polars_lazy_load`, `test_lazy_telemetry_load`,
  `test_lazy_telemetry_stream`, `test_frame_adoption`, `test_elis_e6_numpy_free_polars`,
  `test_polars_without_pandas`, `test_models_polars`, `test_mycenae_m10`, `m11`, `m15`). No existing
  test changed.
- `ty check`: passed. `ruff check`: one error, in the shared `tools/perf/nemea_survey.py:215`, which
  I did not edit. `ruff format`: one line of `nemea_nm5_parity.py`, fixed by hand from its diff and
  not run again.

## 4. Verdict

**SHIP.** The loop takes half the time on a race (8/8 in every run), its process wall drops 20-25% (8/8
in two runs, 4/8 in a noisy third; the file of the first, 376 to 302 ms, was overwritten), and peak memory falls from 355 to 83 MB. The cost is 23 to 37 ms for a script that reads the fastest laps of all drivers and
then most other laps.

## 5. Changelog text

> After a warm `load()` on polars, a loop over the drivers' fastest laps
> (`pick_fastest().get_car_data()` or `.telemetry`) reads those laps only, not every lap of every
> driver: 129 to 61 ms for a race, with 83 MB of peak memory instead of 355. A script that then reads
> the drivers' other laps pays about 23-37 ms more in total.

## 6. Notes for the integrator

- `REVIEW.md`: few lock calls: done, the last checks were joined into four. Sandbox: not used. All jobs had
  ended when I read that note, and the main results are 8 of 8 pairs and above 10%. The losses and the
  qualifying wall are not that clear: measure them there if you want firm sizes.
- `REVIEW.md`, optional points: (1) the trade is yours to decide, nothing changed. (2) and (3) corrected in
  this report. (4) `single_lap_drivers` and `_lazy_telemetry_waves` change outside the lock: left, the worst case is
  one row read more or less, and the path without `load()` does the same with the first. (5) a damaged but
  readable payload gives nulls: left, it is the existing behaviour of a lap read without `load()`.
- The cleaner place for the rule is `core._ensure_lazy_telemetry`, outside my scope (NM10 works
  there). It would also cover `get_fastest_lap_tel()` after `load()`, which still reads a whole row.
  If you move it, keep the `iterlaps()` exception and the batch rule.
- The helper reads `_lazy_telemetry_refs`, `_lazy_lone_drivers`, `_lazy_telemetry_waves` and
  `_lazy_telemetry_from_cache` of the session. If NM10 renames one, change `_holds_lone_lap` too.
- Limit: `iterlaps()` marks every driver with two or more laps in `_lazy_lone_drivers` when the loop
  starts, also when the loop never reads telemetry, and only the next `load()` clears it. A script that
  first walks all laps (to print lap times) and then loops over the fastest laps still reads the rows, as
  before. The fix belongs in `core.py`.
- NM8 also edits `models_polars.py` (`to_pandas`), in other functions. NM2's polars row reads are not
  touched.
- Qualifying is the close case: -25 ms for the loop alone, +25 to +32 when the other laps follow.
- `AGENTS.md`, lazy telemetry paragraph, after "the next reads every pending row": "except that a
  driver's first lone lap (`PolarsLap.telemetry`, `_holds_lone_lap`, Nemea NM5) is built from its
  cached payload; from the third such driver the next row read takes every pending row".
- `tools/perf/README.md`: `nemea_nm5_probe.py` and `nemea_nm5_parity.py` need a line under a Nemea
  heading. Usage is in their docstrings.
- Not run: the whole unit suite, the property suite, the perf gate, any pandas check (no pandas code
  changed) and a cold network run (unit tests cover the cold rule).

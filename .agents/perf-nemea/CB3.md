# CB3. Random call sequences, control against the combined tree

24 December 2026, 11:51 IST. Tree: the combined change of 10:44 IST. Control: `702b260`.

## Verdict

One hang must be fixed before a release (A1). The combined tree and the control both have it, and I could not show
that one hangs sooner. It is on `main` and in no release tag. One small difference of the combined change is a step
back (A2: NM5 and NM4, a lap table that the user edited in place). It does not block the merge. In every other
difference the new answer is right.

| | pandas | polars |
| --- | --- | --- |
| Sequences, cache with stored frames | 4,971 | 2,805 |
| Sequences, stored frames deleted first | 270 | 380 (both trees with the hang fixed) |
| Reported as different | 45: 43 are B1, 1 is B2, 1 was a fault of the tool | 5: 1 is A2, 3 are B3, 1 is a key order (see below) |
| The same against itself (control and control) | 450, 0 differ | 290, 0 differ |

The tool got more edits and a better reference check between the runs, so an early seed gives another sequence now.
The seeds and the settings of each run are in the last section.

## Must be fixed

### A1. A polars session can hang for ever (both trees)

The process stops and never comes back. It can happen at the first telemetry read of a driver, when the lap
payload is in the cache but the driver's stored row is not. From reading the code, a lap that comes from the network
goes through the same writer. I did not test that.

```python
v0 = tif1.get_session(2025, "Bahrain Grand Prix", "Race", lib="polars")
v1 = [v0.laps.pick_laps(23).pick_drivers(d).telemetry for d in ["TSU", "DOO"]]
```

- Cause: `cache.py`, `_set_polars_ipc_frames`. `pl.concat` of one frame returns that same frame, so the
  background thread calls `write_ipc_stream` on the frame object the user holds. Polars locks the frame while it
  writes and needs the GIL to finish. The main thread holds the GIL in `frame.height` and waits for the lock.
- Proof without tif1: `CB3_scripts/polars_lock.py same` hangs, `clone` does not.
- Rate: `CB3_scripts/hang_loop.py` takes one lap of two drivers per round, up to 150 rounds. Both trees hung in 8 of 8
  runs. Combined tree: rounds 1, 4, 6, 6, 10, 12, 2, 11. Control: 18, 20, 25, 10, 5, 35, 3, 2. In the first three
  runs the combined tree always ran first and hung sooner. In the five runs with a changing order it was sooner in 3.
  That proves no difference. Four short scripts, each in a fresh process per tree, did not hang: it is a race.
- Since: the Mycenae round (`ea9821c`), which is not in the tag v0.11.3.
- Fix that I tested on a copy: `_write_polars_ipc(driver_frame.clone())` in `_set_polars_ipc_frames`, the only
  caller. No hang in 3 runs of 150 rounds. A clone shares the columns. I did not change `src`.

### A2. An edited lap table changes the clock of a lap (NM5 and NM4, new wrong, small)

```python
v0 = tif1.get_session(2025, 4, "R", lib="polars")
v1 = v0.load()
v2 = v0.laps
v2.drop_in_place("LapStartTime")
v4 = v0.laps.pick_drivers("NOR").pick_fastest().telemetry   # no Date and SessionTime columns
```

- The control reads the stored driver row, which has the clock. The new code builds the driver's first lap from the
  payload and takes the clock from `session.laps` as it is now. The old answer is right.
- Changed values in `LapStartTime` or `LapStartDate` give other `SessionTime` or `Date` values. pandas does this
  too since NM4. A dropped column is safe on pandas: NM4 then reads the row. NM5 lacks that check.
- Only an in-place edit of `session.laps` before the first telemetry read does this. Without `load()` the
  control behaves the same way.
- Fix for the lost columns, tested on a copy with the sequence above: in `_holds_lone_lap`, add
  `or session._lap_clock(driver, lap_number) is None` to the conditions that return `False`. The check must come before
  the build, because the built frame is memoized at once. The changed values remain. I would accept them and say so.

## Differences in which the new answer is right

### B1. pandas, `pick_driver`: an edit reached the session's table (NM9)

```python
v0 = tif1.get_session(2025, "Bahrain Grand Prix", "Race", lib="pandas")
v1 = v0.laps.pick_driver("ANT")
v1["Compound"].values[:] = v1["Compound"].values[0]
v3 = v0.laps.pick_driver("ANT")
```

In the control `v3` and `session.laps` have the edit, and so has every later session of that weekend in the same
process. The columns are the masked, category and time ones (seen: `Compound`, `LapNumber`, `LapStartTime`),
through `to_numpy()`, `values` or `array`. The new code copies the rows.

Proof that this is the only cause: the same 420 sequences gave 14 differences against the control and 0 against a
control with that one line fixed. In all, 4,022 sequences ran against the fixed control. Two differed: B2, and seed
30226, where the stand-in session of the tool had no laps loaded. The tool is fixed and that seed is equal now.

### B2. pandas: an edit of a lap's telemetry reached the driver's telemetry (NM4)

```python
v0 = tif1.get_session(2025, 4, "R", lib="pandas")
v1 = v0.load()
v2 = v0.laps.pick_driver("STR").iloc[5].get_telemetry()
v2.iloc[:5, 5] = None
v4 = v0.car_data["STR"]
```

In the control the edit is in `car_data["STR"]` and in `pick_driver("STR").telemetry`. In the new tree it is not.
This holds for the first lap of a driver only. The second lap still writes through, in both trees. So the leak
is older than this round and only half gone (`CB3_scripts/edit_probe.py`). In both trees a new read of the same lap
returns the edited frame: it is the same object.

### B3. polars, `delta_time` with telemetry frames (NM6, on the intended list)

`delta_time(tel, lap)` gave empty results and now gives the delta. Three sequences were reported and are the same
change: in two the reference check of the tool was too strict (fixed). In the third, `delta_time(tel, ...)` made
`tel["Time"].to_numpy()` read-only. `tel.to_pandas()` does that on the control too, because polars joins the chunks.

## Intended differences, each checked and not skipped

| Difference | Check | Seen (last two runs per backend) |
| --- | --- | --- |
| Pickle and deep copy work | the new object equals its source; later calls on it equal those of a new session | 176 pandas, 66 polars |
| `session.event` is a `PolarsEvent` | same labels and values as the control's `Event` | 61 |
| Colours on polars | equal to the control's answer for a pandas session | 117 |
| `delta_time` on polars frames | equal to the control's answer after `to_pandas()` | 24 |

## Not a difference of the trees

- pandas: the key order of `fetch_all_laps_telemetry()` changes from run to run, also control against control. The
  tool compares the keys sorted.
- polars without stored rows: that order differed once in 380 and did not come back. In the same run the candidate
  loaded numpy once where the control did not. Both fit the background writer: the answer can come from the
  payloads or from a row that was just written. I did not prove it.

## Can the tool find a fault?

Yes. I broke a copy of the tree twice and compared it with the tree: 300 pandas and 299 polars sequences.

- `_run_rows` without `.copy()`: found, 1 sequence, shrunk to 2 calls. That was too rare, so later runs have more edits.
- `_cut_polars_laps` with a wrong offset (visible only after a lap that was read alone): found in 9 sequences,
  shrunk to 1 or 2 calls.

In the last runs the changed code was reached often: `_lone_lap_frame` built 383 laps, `_run_rows` ran 2,003 times,
`_str_array` 1,331, `_holds_lone_lap` answered yes 356 times, `_cut_polars_laps` ran 349 times, `__setstate__` 105 and 41.

## Not covered

- The network: cold loads, NM10, the first wave, Jolpica. Everything ran offline.
- Threads and several processes at once, `fork`, unpickling in another process.
- After a round trip that the control cannot do, whose session an object belongs to is no longer compared. When an edit
  came before it, later differences are only noted, and at the end only the first session object is compared.
- Speed, memory, log lines and warnings. Exception types are compared; a changed text is only printed (none was).
- Python 3.13 on Linux only, one version of pandas, polars and numpy, with `tif1-native`.
- Charts, the CLI, `tif1.ergast`, `load_async`, 2018 to 2024, testing events, `to_pandas` above 100,000 rows.
- Most values of `fetch_all_laps_telemetry()`: one lap in 16, all of them in a fifth of the calls. The other laps are
  compared by class and length.

## Runs and files

Every comparison ran on the sandbox. One call took 202 s because of the hang, the others less than 3 minutes. "Fixed"
is the control with the line of B1 fixed.

| First seed | pandas | Control | polars | Note |
| --- | --- | --- | --- | --- |
| 1000 | 386 | plain | 442 | few edits |
| 10000 | 563 | plain | 630 | more edits from here |
| 20000 | 788 | fixed | 556 | unit conversions from here |
| 30000 | 339 | fixed | 385 | |
| 40000 | 270 | fixed | - | no stored frames; polars hung (A1) |
| 50000 | 615 | fixed | - | |
| 60000 | 1,192 | fixed | 792 | final tool |
| 70000 | - | both with `clone()` | 380 | no stored frames |
| 80000 | 668 | fixed | - | final tool |
| 90000 | 420 | plain, then fixed | - | the same sequences twice, counted once |

- `tools/perf/nemea_sequences.py`: `run`, `show` (print sequences) and `check` (run written sequences). A line is
  in `tools/perf/README.md`.
- `CB3_scripts/`: `pandas.txt`, `polars.txt`, `hang.txt` for `check`; `polars_lock.py`, `hang_loop.py`, `edit_probe.py`.
- Seen on the way in the combined tree (the control has the same lines): a script that keeps `get_cache()` in a global can print an ignored
  `AttributeError` (`os.getpid`) from `Cache.__del__` at exit. The exit code stays 0.
- `src` is unchanged.

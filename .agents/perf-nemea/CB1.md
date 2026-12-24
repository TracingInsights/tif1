# CB1: the changes together on a pandas session (24 December 2026)

**Not ready: 2 points to fix.** Both give wrong telemetry values without an error in a session after `load()`, where the
control is right. I found no other wrong frame in the load orders, forks, copies and thread tests, and one unlikely case with a
damaged payload (Optional, 2).

Script: `tools/perf/nemea_cb1_seams.py`. It runs each scenario in a fresh process on the control and on this tree and
compares the answers. All runs were on the sandbox (4 cores), 2025 Bahrain race, offline.
Suggested patch for both points: `.agents/perf-nemea/CB1_suggested.patch`. It is not applied to `src`.

## Must fix

Both faults have the same cause. Before NM4, a session after `load()` took every lap from the stored driver row. Now the
first lap of a driver comes from the cached payload and from `session.laps`. A script can change both.

### 1. An edit of a lap frame reaches the next session

`src/tif1/cache.py:1787` (NM4 reads the payload) with `src/tif1/core_utils/helpers.py:945` (`nGear` and `DRS` wrap the
payload's array, no copy) and `src/tif1/core.py:7927`.

```python
a = tif1.get_session(2025, "Bahrain Grand Prix", "Race", lib="pandas")      # no load()
tel = a.laps.pick_drivers("VER").pick_fastest().telemetry
tel.loc[0:200, "nGear"] = 0
b = tif1.get_session(2025, "Bahrain Grand Prix", "Race", lib="pandas")
b.load()
b.laps.pick_drivers("VER").pick_fastest().telemetry["nGear"].min()          # control 2, this tree 0
```

- The edit goes into the parsed payload, which all sessions of the process share. No warning is given.
- NM4 copies the payload for its own frame, so an edit of a lone lap is harmless. The other builders do not copy: a lap
  read without `load()`, and a batch built from payloads.
- The missing copy is old. The control has the wrong value too when session `b` does not call `load()`. New is that a
  loaded session gets it.
- With NM12 it is easier to reach. An edit in a `copy.deepcopy(session)` or in an unpickled lap changes the lap in the
  original session, when the original has not read that lap yet.
- Only the integer channels leak (`nGear`, `DRS`), tested column by column for four drivers. `DRS` changed nothing for
  LEC and PIA, probably because it is constant in those laps (not checked).

Patch: copy the integer channels in `_typed_channel_from_array`.

```python
            return pd.arrays.IntegerArray(
                values.astype("int64"), np.zeros(len(values), dtype=bool)
            )
...
    if name in _NUMERIC_TELEMETRY_CHANNELS:
        return values.copy() if kind in "iu" else values
```

### 2. An edit of `session.laps` changes the clock of some laps

`src/tif1/core.py:1342` (`lap_clock = self._lap_clock`) and `src/tif1/cache.py:1800`.

```python
s.load()
s.laps["LapStartTime"] = s.laps["LapStartTime"].dt.total_seconds() / 60
s.laps.pick_drivers("VER").pick_fastest().telemetry["SessionTime"].iloc[0]
# control 0 days 01:42:35.54, this tree 0 days 00:01:42.59
```

The same happens when the edit comes before `load()`. The driver's second lap comes from the row and keeps the right clock, so one session holds two clocks.

| Edit of `session.laps` | Lone lap, this tree | Control |
| --- | --- | --- |
| `LapStartTime` in minutes | `SessionTime` 00:01:42.59 | 01:42:35.54 |
| `LapStartTime` minus the first start | 00:47:00.63 | 01:42:35.54 |
| `LapStartTime` rounded to seconds | 01:42:36 | 01:42:35.54 |
| `laps.loc[:, "LapStartTime"] = Timedelta(0)` | 00:00:00 | 01:42:35.54 |
| `LapStartDate` as `.dt.date` | `Date` 2025-04-13 00:00:00 | 15:50:49.807 |
| `LapStartDate` as text | `Date` is `NaT` | 15:50:49.807 |
| `LapStartDate` with a time zone | right, but numpy prints a warning | right, no warning |

Seconds, strings, a dropped column and other dtypes for `Driver` and `LapNumber` give the right answer.
The control reads the edited table too when `load()` was not called. New is the case after `load()`.

Patch: `lap_clock` reads the clock from the table as it was loaded, not from `session.laps`. The process' lap cache holds
that table (copy-on-write). The new method is `_loaded_lap_clock` in the patch file. When the table is not there it returns
None, and `_lone_lap_frame` must then leave the lap to the row. Without that line the adopter adds the clock from the edited table:

```python
        clock = None if self.lap_clock is None else self.lap_clock(driver, lap)
        if clock is None and self.lap_clock is not None:
            return None
```

### The patch, tested

On a scratch copy of this tree on the sandbox, with `CB1_suggested.patch`:

- Both faults are gone: 0 answers differ in `poison`, `poison_same_session`, `poison_columns`, `clock` (all 12 edits, no
  numpy warning) and `edit_before_load`. Edits in a deep copy or an unpickled lap stay there.
- NM4 still works: the unedited runs read the same rows and payloads as before, and 1,405 of 1,405 lone laps equal the row's lap.
- 247 tests pass: `test_nemea_nm4`, `nm9`, `nm12`, `nf5`, `nm10`, `test_native_decoder`, `test_telemetry_build_paths`.
- Cost: about 45 us per lone lap for the memory check, so about 1 ms in a loop over 20 drivers. I measured this in a
  check job, so take it as an estimate. I ran no A/B.
- By reading: `load_async()` and `get_fastest_lap_tel()` do not put the table in the lap cache. After them the row
  answers. That is right, but without NM4's gain. The integrator can store the table there too.
- Please add a test for each fault. The two examples above are enough.

## Optional

1. `src/tif1/cache.py:1840`, `1879` and `1919`: threads that read laps of the same session can raise
   `RuntimeError: dictionary changed size during iteration` out of `lap.telemetry`. This is old. With 8 threads and a
   switch interval of 1 us, one driver: 105 errors in 12 rounds on the control, 154 in 22 rounds here. All drivers,
   one lap each: 34 in 7 rounds on the control, 0 in 14 rounds here. No frame was wrong in either tree.
   Fix: loop over `list(self._telemetry_sources.values())`.
2. A payload that is valid JSON but damaged now wins over a good row for a driver's first lap. Without `speed` the
   frame has no `Speed` column; a short or text channel gives wrong values. The control gives the row. Both rows are
   written from the same payload, so I do not expect this in practice.
3. `NM4.md` still has `CHECKS_PLACEHOLDER`. You can use the parity line below.

## Checked and fine

- `nemea_nm4_parity.py` on the combined tree: 1,405 laps built both ways, 0 differ, with the native decoder and with
  `TIF1_DISABLE_NATIVE=1`. This covers NM4 with NF5's strings and the `lap_clock` line.
- 16 orders of `load()` (lazy, eager, laps only, twice), lone laps, second laps, `Laps.telemetry`, `car_data`,
  `iterlaps`, `get_fastest_laps_tels`, `get_fastest_lap_tel`, `get_driver().get_lap()` and
  `fetch_all_laps_telemetry()`: 0 differ.
- NM9's copied runs: writes through `to_numpy()`, `values` and `array` of every column stay in their frame, in both
  directions, for `pick_drivers`, `pick_driver` and `pick_team`. The control leaks for `pick_driver("VER")`.
- Edits of a frame read after `load()` (a lap, `get_telemetry()`, all laps, `car_data`) do not reach a new session. In
  the same session they no longer reach the merged frame of the driver, which the control allowed.
- NM12: pickle and deepcopy of a session in four states, with and without a second `load()`: laps, second laps and
  merged telemetry equal the original's.
- Fork: four children at once on an inherited session, on a pickled one, on both in one child, and while rows are read
  ahead: same answers, no hang.
- Damaged cache: payload cut, random bytes, broken JSON or gone; row cut, random bytes, gone or with four laps; both
  damaged. Same answers as the control, apart from Optional 2. NM1's rows are read as a miss when they are damaged.
- Cache closed, cleared, invalidated, set to read-only, moved to a fresh folder or turned off after `load()`: same.
  A cache on read-only files cannot be opened in either tree, so both sessions go to the network (old).
- A cold session in an empty folder (files from memory), then a second session in the same process: same frames, no
  file asked twice by the cold loop. The second session fetched its laps in waves here, so this does not test NM4.
- 8 threads on the same lap, on one driver and on all drivers: no wrong frame.

Line for `tools/perf/README.md`: "`nemea_cb1_seams.py`: pandas answers of two trees in 14 scenarios (edits, load orders,
threads, fork, copies, damaged and cold caches). `SCENARIO ... --verbose` runs some of them and shows the reads."

Not checked: Windows, macOS, Pyodide, Python versions other than 3.13, speed, polars, the whole unit suite.

# Nemea round: results

24 December 2026. Control: `702b260` (`main` after the Mycenae merge). Medians in ms, control to candidate, fresh
processes in interleaved pairs, warm cache, 2025 Bahrain race, on the test server (4 cores, 8 GB) unless a line says
"laptop". Ship rule: at least 6 of 8 pairs (or 12 of 16) and 3% of the wall or a clear win of the phase, and the same
answers. The laptop was not used for measurements after 09:46 IST.

| # | Idea | Verdict | Main result |
| --- | --- | --- | --- |
| NM1 | no huge pages for cache rows | ship | fragmented memory: 20 rows 633 -> 83 (laptop); healthy memory: 6-10 slower for 20 drivers |
| NM2 | read the next driver's row ahead | reject | 17 ms in one loop only, loses for 7 drivers, could give stale rows |
| NM3 | hold a driver's decoded row | ship, limited to 6 drivers | third request 51 -> 18 (8/8), wall 434 -> 391 (6/8); about 80 MB; second request 47 -> 56 |
| NM4 | pandas: first lap from its payload | ship | fastest-lap loop 104 -> 68 (8/8), wall 365 -> 322 (7/8), 391 -> 157 MB |
| NM5 | the same on polars | ship | 129 -> 61 (laptop); combined tree of 12:05 IST on the test server 75 -> 32 (8/8), 357 -> 88 MB |
| NM6 | `tif1.utils` without early imports | ship | import 161 -> 0.4 in a polars script; 1,000 `to_datetime` 136 -> 1 |
| NM7 | `session.event` on polars without pandas | ship (approved by the owner) | first read 360 -> 1 (laptop); type is now `PolarsEvent` |
| NM8 | `to_pandas` without pyarrow's threads | ship | first call 185 -> 153, later 3.6 -> 1.2 |
| NM9 | faster picks on pandas | ship | 20 picks 12.4 -> 3.7 |
| NM10 | cold loop fetches laps ahead | ship | pandas wall 1182 -> 670, polars 1024 -> 431 (4/5 each, real CDN) |
| NM11 | Python 3.15 lazy imports | reject | no win in tif1's scripts |
| NM12 | pickling and `multiprocessing` | ship | feature: raised `TypeError` before |
| NF1 | text index in system memory | ship | `results` 43 -> 7 on fragmented memory (laptop), 6.6 -> 4.4 on healthy memory |
| NF2 | smaller start of a polars process | ship, phase only | 18.6 -> 16.0 |
| NF3 | decode in worker threads | reject, one fix kept | text columns 54-81 -> 12-19 on fragmented memory (laptop) |
| NF4 | polars `iterlaps` reads in threads | ship | wall 255 -> 236 (14/16) |
| NF5 | cheaper pick then telemetry | ship | 6.7 -> 4.4 on top of NM9; 7.9 -> 4.4 for both together |
| NF6 | faster PNG encoding | ship | chart calls 142 -> 133, 149 -> 141, 143 -> 133; files 6-7% larger |
| NF7 | row decoder in Rust | not now | needs a `tif1-native` release; a release without Mac wheels would break `pip install tif1` there. Prototype: `NF7_native.patch` |
| FL1 | pandas `car_data` of every driver | ship | loop 190 -> 140, wall 460 -> 423 (8/8 both). Measured with a lap-join shortcut that was then removed: it gained nothing on its own (122.7 against 122.5) |
| FL2 | polars `car_data` of every driver, without `load()` | ship | final sources: loop 181 -> 82, wall 311 -> 208 (8/8 both; earlier runs 162 -> 64 and 191 -> 92); up to 138 MB more when a loop stops at ten drivers, 8 ms more for a later `fetch_all_laps_telemetry()` |

CB1, CB2 and CB3 tested the combined tree, CB4 wrote the texts.

## Faults the combined tests found

No test of a single change saw these. Each has a fix and a test.

| Fault | Where it was | Found by |
| --- | --- | --- |
| A polars script hangs for ever: the background writer and the script use one frame | `main` since Mycenae, in no release | CB3 |
| A forked worker uses its parent's HTTPS connection and can get another worker's lap | `main` (tested); 0.11.3 has the same code (read, not tested) | CB2 |
| A forked worker hangs on a download or waits up to 30 s per cache write | `main`, and new with NM12 | CB2 |
| Laps read before `load()` start the download of the race (1,125 files, not 57) | this round only | CB2 |
| `import tif1.utils` fails while another thread imports pandas | this round only | CB2 |
| An edit of `session.laps` reaches the clock of a lap after `load()` | this round only | CB1, CB3 |
| `nGear` and `DRS` edits of a lap reach later sessions | `main` without `load()`; new after `load()` | CB1 |
| `RuntimeError: dictionary changed size during iteration` with several threads | `main` | CB1 |

## Combined tree

All 18 changes and fixes, 8 pairs, 12:05 IST (`combined_pandas.json`, `combined_polars.json`), before the edits of
12:14 IST and the fixes after the final review (from 12:32 IST). 12:14: FL1 lost its lap-join shortcut (122.7 against 122.5 ms
on its own) and FL2 no longer reads a held row twice. After the review: the fork code, and a check of the lap clock for each
lone lap on polars (not timed). Wall
of the whole script; all of them call `load()` (`season_warm` without telemetry).

| Script (`nemea_survey.py` flow) | pandas wall | pairs | polars wall | pairs |
| --- | --- | --- | --- | --- |
| `utils` | 544 -> 244 | 8/8 | 615 -> 309 | 8/8 |
| `car_data_all` | 523 -> 408 | 8/8 | 251 -> 234 | 8/8 |
| `driver_loop` | 338 -> 277 | 8/8 | 217 -> 171 | 8/8 |
| `quali` | 252 -> 235 | 6/8 | 136 -> 136 | 2/8 |
| `lap_tel_loop` | 277 -> 281 | 4/8 | 160 -> 152 | 4/8 |
| `results_loop` | 254 -> 253 | 4/8 | 150 -> 150 | 4/8 |
| `season_warm` | 271 -> 270 | 3/8 | 148 -> 144 | 7/8 |

Peak memory: `driver_loop` pandas 370 -> 135 MB, polars 357 -> 88 MB; `car_data_all` pandas 375 -> 426 MB (NM3), polars
362 -> 341 MB. On polars the first `delta_time` pays the pandas import (23 -> 160 ms) that `import tif1.utils` paid.

Without `load()` (`nemea_floor.py`, 12:03 IST, last section of `FLOOR.md`): polars `car_data` of every driver 283 -> 194 ms
(8/8), where a script that only starts, imports polars and reads the same rows one by one takes 204 ms; pandas 391 -> 337 (6/8)
against 329 ms. Polars all telemetry 173 -> 158 (7/8). Opening a session, laps with results, and one fastest lap: no change.

## Random call sequences on the final sources

`nemea_sequences.py`, against `702b260`, 13:00-13:13 IST (laptop, values only):

| Library, seeds from | Sequences | Not wanted | Cause |
| --- | --- | --- | --- |
| pandas, 600000 | 896 | 17 | two leaks of `702b260`: `pick_driver` shares its arrays, `nGear`/`DRS` share the parsed payload |
| pandas, 600000, against `702b260` with these two closed (three lines) | 780 | 0 | all 17 seeds are in this run |
| polars, 700000 | 900 | 1 | `delta_time` of a bare polars column raised `AttributeError` (new with NM6); fixed, with a test |

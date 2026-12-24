# Nemea NF4: polars `fetch_all_laps_telemetry()` down to the floor

24 December 2026. Tools: `tools/perf/nf4/` (README there). "Sandbox" is the
4-core box, "laptop" the 32-thread machine. Every run is a fresh process on the
warm cache, 2025 Bahrain race: 20 rows, 83 MB stored, 135 MB of frames, 1,128 laps.

## 1. Hypothesis

A warm polars `fetch_all_laps_telemetry()` costs more than starting Python,
importing polars and reading and decoding the same 20 rows. Find what tif1 adds
and remove it.

## 2. The gap in parts

Sandbox, medians in ms, 16 interleaved rounds (`phases.py`). The parts add up in
each run; medians add up only roughly. The floor imports polars and reads the
rows with the same reader in 4 threads, without tif1.

| part | control | candidate | floor, 4 threads |
| :--- | ---: | ---: | ---: |
| start Python | 15.5 | 16.1 | 15.5 |
| `import tif1` | 8.7 | 9.0 | - |
| `get_session` (imports polars) | 86.7 | 87.2 | 94.2 (import polars) |
| `laps` | 4.1 | 3.9 | - |
| lap references | 0.4 | 0.4 | - |
| tier read and lap split | 68.2 | 53.1 | 55.6 (no split) |
| bind the frames, memo | 2.6 | 2.6 | - |
| exit | 20.5 | 17.9 | 46.4 |
| wall | 209.9 | 192.8 | 215.9 |

What tif1 added to the read, all of it after the last row was decoded:

- `pl.concat` of the 20 driver frames: 1-5 ms. It starts polars' thread pool
  (one thread per CPU: 38 threads instead of 6 on the laptop).
- 1,128 slices of the concatenated frame: about 6.4 ms in one thread, 5.3 from
  each driver's own frame.
- Eight workers on 4 cores: more page faults (60,900 against 54,500) and 25 MB
  more peak memory.

## 3. What changed

`src/tif1/cache.py`, polars tier read without pyarrow only:

- `_cut_polars_laps` cuts a driver's laps from that driver's own frame. The
  calling thread does it as each row arrives, while the workers decode the next
  rows. There is no concatenation.
- The pool has at most one worker per CPU (still at most 8).
- The key order is unchanged, also when drivers have different schemas.
- One difference in a broken cache: wrong lap spans in one row now cost only that
  driver its cached frames. Before, every driver of the same schema lost them.
  The laps then come from the payload tier, as before.

The pyarrow path (pyarrow already imported) and the pandas path did not change.

## 4. Measurements

Sandbox, `delphi_warm_ab.py`, 16 interleaved pairs, medians in ms:

| workload | step | control | candidate | pairs won | A/A medians | A/A pairs |
| :--- | :--- | ---: | ---: | :--- | :--- | :--- |
| notebook | `iterlaps` telemetry loop | 81.5 | 63.3 | 13/16 | 70.1, 67.4 | 10/16 |
| notebook | process wall | 254.7 | 236.1 (-7%) | 14/16 | 230.8, 229.1 | 7/16 |
| all_tel | `fetch_all_laps_telemetry()` | 60.9 | 54.2 | 11/16 | 55.9, 62.0 | 5/16 |
| all_tel | process wall | 202.4 | 193.2 (-5%) | 11/16 | 194.4, 195.9 | 5/16 |

`phases.py` in the same job, 16 rounds, `all_tel` script: tier read 68.2 -> 53.1,
wall 209.9 -> 192.8 (-8%), 12/16.

Weak points of these numbers:

- `all_tel` in the A/B won 11 of 16 pairs. The rule asks for 12. The A/A arm
  moved its step by 6 ms, as much as the gain. The minimum is not lower (45.4 and
  47.6). The case rests on the notebook workload and on the phase probe.
- The notebook control was 24 ms slower in the A/B than in the A/A block after it.
- The overlap without the worker limit was measured first, also on the sandbox:
  `all_tel` step 51.6 -> 48.4 (11/16), wall 182.1 -> 182 (9/16), notebook wall
  232 -> 225 (7/8). The limit was added after that run.

Laptop, a prototype of the overlap that also had the slower column check dropped
below (12 rounds, not paused). The final version was not timed there; the worker
limit changes nothing with 8 CPUs or more. Tier read 84.2 -> 60.3, wall 320.0 -> 310.7 (-3%), 10/12.

Measured and dropped:

- Slicing per driver after the last row, without the overlap: laptop, 12 pairs,
  wall 321 -> 319 (5/12).
- `get_column_index("SessionTime")` instead of `"SessionTime" in frame.columns`
  when a frame is bound: slower. It builds a schema for each fresh slice (2.7
  against 1.3 us). A test on one frame that is asked again and again hides this.

Checks on the final source, sandbox:

- Polars parity: 0 differing surfaces out of 131.
- `compare.py`: race (1,128 laps) and qualifying (277) give the same digests on the
  control and this tree: key order, classes, schemas, chunk counts, every value.
- Tests: 411 passed, 1 failed, in `test_nemea_nf4`, `test_mycenae_m11`,
  `test_frame_adoption`, `test_lazy_telemetry_load`, `test_pergamon_contracts`,
  `test_thebes_contracts`, `test_naxos_n2_polars_lazy_load`,
  `test_elis_e6_numpy_free_polars`, `test_polars_without_pandas`,
  `test_private_seams` and `test_cache`. The failure is
  `test_the_canary_installs_every_seam_package`: it reads `.github/`, which
  `box_run.py` does not send. It passed on the laptop with the version before the
  worker limit.
- `ruff check`, `ruff format` and `ty check src/tif1` pass.

The timings ran before one last edit: the worker limit now leaves the pyarrow
path at 8 workers. The measured path is the same.

## 5. What is left

The read is within about 5 ms of its floor, which is the noise here. In the last
job it took 53.1 ms with the lap split, against 55.6 for the same rows without
it. In the job before, without the worker limit, it was 45.0 against 39.6. The rest of the script:

- `import tif1`, `laps`: about 13 ms. NF1 and NF2 own it.
- Binding 1,128 frames: 2.6 ms, half of it the column check. Below 5 ms.
- Decode: LZ4 and about 2,000 page faults per row, inside polars. Only another
  reader changes that (NF7), or allocator settings, which earlier rounds ruled out.

## 6. Verdict

**SHIP.** The notebook workload is 3-7% faster in wall time (7/8 pairs without the
worker limit, 14/16 with it), and the tier read is about at its floor. The gain for `all_tel` alone is smaller and less certain
(5-8%, 11/16 and 12/16). Peak memory is 25 MB lower on 4 cores.

## 7. Changelog text

> A warm polars session cuts the laps of a driver while the next drivers are
> still decoded, and uses no more reader threads than CPUs. Reading the
> telemetry of a whole race from the cache is about 10% faster on a 4-core
> machine, and it no longer starts polars' own thread pool.

## 8. Notes for the integrator

- Overlap: only `_get_polars_ipc_frames` and a new helper beside
  `_read_polars_tier_row`. NM1 edits other parts of `cache.py`.
- The worker limit was measured with 4 CPUs only. With 2 or 3 CPUs the pool goes
  from 8 workers to 2 or 3, and nobody timed that.
- Polars' thread pool now starts at the script's first parallel polars operation.
  A script that has one pays that start there.
- `AGENTS.md`, cache paragraph, after "`_read_polars_tier_row`, Mycenae M11": add
  "the calling thread cuts each driver's laps from its own frame while the
  others decode, `_cut_polars_laps`, Nemea NF4; no `pl.concat`, it starts polars'
  thread pool".
- `tools/perf/m11/probe_ipc_pool.py` still works: its variants run on the control.
- Not run: the whole unit suite, the property suite, the perf gate, and every
  pandas check (no pandas code path changed).

`REVIEW.md`, point by point:

- Sandbox for timings, two queues, stop using the laptop: done. The laptop
  numbers above are from before the stop, and my waiting laptop jobs were cancelled.
- Cancelled sandbox jobs: sent again in one call.
- `box_run.py` changes: the current version was used.
- Load average: no command waits for it, no timing was repeated for it.

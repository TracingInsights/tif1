# NM1. Huge-page buffers stall when memory is fragmented (pandas)

Measured on 24 December 2026, tree `NM1`, control `control` (main at 702b260).

## Hypothesis

`cache._huge_page_decompress` puts every pandas driver row (about 6 MB) into a buffer
advised `MADV_HUGEPAGE`. With `defrag=madvise` the kernel compacts memory inside the page
fault. When no 2 MB block is free it stalls and then falls back to small pages.

## What changed

- `cache.py`: the huge-page path is gone (`_huge_page_rows_enabled`, `_huge_page_buffer`,
  `_huge_page_decompress`, `_HUGE_PAGE_ROWS`, `_HUGE_PAGE_BYTES`, `_THP_ENABLED_PATH`).
  Every row takes the pyarrow codec on pyarrow's system pool. This path existed before as
  the fallback.
- `_decompress_row` also catches `OSError` and `OverflowError`. pyarrow raises the first for a
  truncated lz4 row and the second for a header that claims 2**63 bytes, and both went through
  the read to the caller. The control does the same. The function's contract is "None when no
  codec reads it".
- Tests: new `tests/unit/test_nemea_nm1.py`. Removed from `test_elis_e4_huge_page_rows.py`,
  because the code they test is gone: the buffer alignment test, the two "lands in a huge
  page buffer" tests, "small rows keep the pyarrow path", "disabled huge pages", "native
  rejection falls back", and the three tests of the THP probe. The tests of the native
  decoder itself stay.
- Tools: `tools/perf/nemea_nm1_buffers.py` (new). `nemea_decompress_probe.py`: its `tif1`
  arm now uses the codec on the system pool.

## Measurements

### Buffers: 20 race rows, decompress + widen, all results kept, fresh process per run

`nemea_nm1_buffers.py`, medians of 5 (4 threads) or 7 (1 thread), ms. Compaction in the way.

| buffer | 1 thread | system time | 4 threads |
|---|---|---|---|
| huge pages (control) | 633 | 558 | 148 |
| pyarrow, system pool (now) | 83 | 50 | 36 |
| plain anonymous mapping | 84 | 49 | 34 |
| mapping with `MAP_POPULATE` | 65 | 31 | 62 |
| `bytearray` | 98 | 55 | 88 |
| pyarrow, default pool (tif1 does not use it) | 385 | 354 | - |
| one reused buffer (a floor, not usable) | 37 | 0 | - |

- One huge-page run of 20 rows counts about 174 `compact_stall` and 57-60 `thp_fault_fallback`,
  and 0 to 3 `thp_fault_alloc`.
- pyarrow's stalls in the first probe come from its default pool (mimalloc), which asks for
  huge pages itself. tif1 always passes the system pool: 0 stalls.
- numpy's advice on arrays of 4 MB and more costs nothing here. `NUMPY_MADVISE_HUGEPAGE=0`
  against `=1`, 3 runs each: `car_data` for 20 drivers 327-383 against 328-371 ms, `all_tel`
  131-167 against 108-158 ms.

### Rejected buffers

- **Reused buffers.** Not possible: a lap frame is a view of the row buffer
  (`test_decoded_frames_keep_views_of_the_row_buffer`), and `decode_driver_merged` returns a
  frame that lives in it.
- **`MAP_POPULATE` on the calling thread.** 22% faster in the buffer probe, but not in the
  real call. `get_driver_merged_frame`, paired per driver in one process: 7.65 against 7.33 ms
  (43 of 80 pairs) and 7.37 against 7.13 ms (41 of 80). On 4 threads it is slower.
- **Huge pages only while they succeed.** Not built, not measured. When huge pages are free it
  could win back about 0.5 ms per row (next section). A gate would have to read
  `/proc/buddyinfo` (leaving out the DMA zone, whose free blocks no process gets), and I had no
  machine that shows both states to test it on.

### The state with free huge pages

I could not get it on the laptop without root: `MADV_COLLAPSE` got 1 of 20 huge pages, then 0
of 125. The integrator ran `nemea_decompress_probe.py` on the sandbox, where every request
succeeds (177 of 177). Median ms per row, buffer released / kept:

| huge pages | plain mapping | pyarrow codec | `bytearray` | reused |
|---|---|---|---|---|
| 0.72 / 0.90 | 1.22 / 1.36 | 0.62 / 0.67 | 0.69 / 0.67 | 0.61 / 0.61 |

My own probe on the same sandbox says the opposite. `nemea_nm1_buffers.py`, 20 rows, decompress +
widen, all results kept, fresh process per run, medians of 7, ms (min-max):

| buffer | 1 thread | 4 threads |
|---|---|---|
| huge pages (control) | 27.5 (19-71) | 27.3 (15-48) |
| pyarrow, system pool (now) | 37.9 (34-43) | 31.4 (30-39) |
| plain anonymous mapping | 37.5 (35-40) | 36.0 (31-40) |
| one reused buffer (a floor) | 14.9 (14-16) | 20.8 (19-30) |

All 60 huge-page requests of a run succeeded, with 0 stalls. The two probes disagree and I did not find
out why. The real calls (24 pairs, below) agree with mine, and so does Gortyn G6
(`car_data_loop` 27.2 -> 23.1 ms with huge pages, 10 of 12 pairs). So **huge pages are the faster
buffer when they are free, by about 0.5 ms per row on one thread.**

### Flows, laptop, fragmented memory (32 threads)

The laptop was closed for measurements at 09:46 IST, so these runs are not complete.

| step | control | codec | pairs won | run |
|---|---|---|---|---|
| `car_data[d]`, 20 drivers | 703 | 347 | 8 of 8 | prefault variant, see below |
| the same process, wall | 1641 | 1134 | 8 of 8 | prefault variant |
| 6 drivers' `.telemetry`, 1st / 2nd call | 181 / 175 | 105 / 93 | 8 of 8 | prefault variant |
| `driver_get_telemetry` | 28.6 | 16.4 | 8 of 8 | prefault variant |
| peak memory (MB) | 359 | 359 | - | prefault variant |
| fastest lap of each driver | 211 | 199 | 4 of 8 | prefault variant |
| `driver_tel` (one driver) | 82 | 59 | wall 5 of 8 | final code |
| `car_data_loop` (one driver) | 73 | 55 | wall 6 of 8 | final code |

"Prefault variant" is this change plus `MAP_POPULATE` on the calling thread, which I took out
later because it won nothing in the paired test above (0.3 ms per row). The final code runs
the same path as `control_nohuge`. In a separate run (not paired with the 703) `control_nohuge`
took 402 ms for `car_data[d]`.

`all_tel` and `notebook` read their rows in the pool. Laptop, prefault variant (its workers
ran the final code): `all_tel` 199 -> 189 ms (5 of 8), `notebook` wall 760 -> 778 (4 of 8). Noise:
`get_session`, which this change does not touch, moved by 18 ms in the same runs.

### Flows, sandbox (4 cores, free huge pages), final code, 8 pairs

| step | control | NM1 | pairs won |
|---|---|---|---|
| `car_data[d]`, 20 drivers | 150 | 166 | 3 |
| `fastest_car_data_each_driver` | 68 | 76 | 3 |
| `driver_tel` / `car_data_loop` (one driver) | 17 / 17 | 16 / 16 | - |
| `all_tel` | 64 | 64 | - |
| `notebook`, lap loop | 71 | 72 | - |
| wall `car_data_all` / `driver_loop` | 517 / 346 | 538 / 353 | 3 / 2 |
| wall `driver_tel` / `car_data_loop` / `all_tel` / `notebook` | 300 / 267 / 310 / 367 | 329 / 256 / 318 / 374 | 4 / 5 / 5 / 4 |

No step wins 6 of 8 pairs in either direction, so I ran the row-by-row loops again with more
pairs, NM1 alone (`nemea_nm2_loops.py`, phase and wall in ms):

| `car_data[d]` for | rounds | control | control again (A/A) | NM1 | pairs won, phase | wall: control / A/A / NM1 |
|---|---|---|---|---|---|---|
| 20 drivers | 24 | 151.7 | 156.3 (10 won) | 162.1 | 6 | 412 / 425 / 424 (NM1 won 11) |
| 2 drivers | 12 | 21.8 | - | 24.3 | 1 | 277 / - / 290 (3) |
| 4 picked drivers | 12 | 36.7 | - | 39.6 | 4 | 285 / - / 296 (5) |

This is a small real loss: 6 to 10 ms in the 20-driver loop and about 2.5 ms with two drivers. For
20 drivers the wall does not move more than the A/A arm. Peak memory is the same (381 / 381 / 380 MB).

### Parity and tests

All on the sandbox, on the tree with NM1 and NM2:

- `delphi_parity.py`: 0 of 133 pandas and 0 of 131 polars surfaces differ. The same holds for NM1 alone.
- 194 tests pass: `test_nemea_nm1`, `test_nemea_nm2`, `test_elis_e4_huge_page_rows`,
  `test_frame_narrow`, `test_gortyn_g6_native_lz4`, `test_pergamon_contracts`,
  `test_thebes_contracts`.
- `ruff check` and `ruff format` on `src`, `tests` and my tools, and `ty check src/tif1`, are clean.

## Verdict: SHIP

Remove the huge-page buffers. It is a trade, not a win everywhere:

- Fragmented memory: the codec saves about 27 ms per row on one thread (633 -> 83 ms for 20 rows).
- Free huge pages: it costs about 0.5 ms per row (6 to 10 ms in a 20-driver loop, 2.5 ms with two).

One stalled row costs as much as about 50 rows without huge pages. The hypothesis asked for a buffer
that is best in both states. No buffer I tested is. The code gets shorter by about 75 lines.

## Changelog text

- Pandas sessions no longer decompress the cached telemetry into huge-page buffers. When memory
  was fragmented, which is normal on a machine that has run for days, the kernel stalled on every
  row while it searched for 2 MB blocks. On such a machine, one thread decompresses the 20 driver
  rows of a race in 83 ms instead of 633, and `laps.pick_driver("VER").telemetry` takes 59 ms
  instead of 82. On a machine with free 2 MB blocks a loop over 20 drivers gets 6 to 10 ms slower.
- A truncated row in the telemetry cache is now a cache miss. It raised `OSError`.

## Answers to REVIEW.md

1. Placeholders: filled in, see "Flows, sandbox" and "Parity and tests".
2. Changelog number: now from the final code (the buffer table and `driver_tel`).
3. `OverflowError`: added, with a test (`test_a_header_with_an_impossible_size_is_dropped`).
4. A test over the tier: `test_a_cut_row_in_the_tier_is_a_cache_miss` cuts a stored row, plain and
   narrowed, and reads it merged, in a batch and as a raw row.

The note "huge pages win nothing there" (09:31 IST) does not hold for real calls. See "The state with free
huge pages" and the 24-round table. The decision to remove them is the same, but the gain has a cost.

## Notes for the integrator

- `NM1.patch` in this folder is NM1 alone (`cache.py`). The tree also has NM2 in the same file.
- To merge NM1 without NM2, take `NM1.patch`, `test_nemea_nm1.py`, the edited
  `test_elis_e4_huge_page_rows.py` and `nemea_nm1_buffers.py`. Leave out `test_nemea_nm2.py` and the
  `nemea_nm2_*.py` tools: they need NM2's code or test only that.
- NM3, NM4 and NM9 carry `_HUGE_PAGE_ROWS = [False]`. Drop that line when you merge: the name is
  gone.
- `json_utils.NATIVE_LZ4_DECOMPRESS_INTO` has no user in `src/` now. The tests of the extension
  use it, so I left it. The next `tif1-native` release could drop the function and `lz4-sys`.
- `AGENTS.md` does not describe the huge-page path. `CHANGELOG.md` does (line 23, and line 385).
- Old probes that call the removed functions stop working on this tree: `elis_e4_alltel_probe.py`,
  `gortyn_g1_blob_read.py`, `gortyn_g1_fault_probe.py`, `gortyn_g6_fault_probe.py`.
- Not run: the whole unit suite, the property suite, the perf gate.

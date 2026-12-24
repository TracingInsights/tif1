# NF7. The native ceiling: one Rust call per driver row

Verdict: **REJECT for now**. The prototype works and gives the same values. On pandas the native call is worth
about 1 ms more than a one-argument Python fix. On polars one flow of three gains 5.5% of the wall, and that
gain repeats. It does not pay for 862 lines of Rust, a release, and a second decoder to keep in step. If
`tif1-native` 0.3.0 is released anyway, the polars half (590 lines) can go along: that is the owner's choice.

## Hypothesis

A driver row of the frame tier is read by SQLite, decompressed (lz4), widened (numpy) and split into laps
(pandas or polars objects). One Rust call without the GIL could do the last three steps and make
`car_data[d]` and `fetch_all_laps_telemetry()` faster.

## What changed

Nothing in `src/`. The prototype is outside the library:

| File | Lines | What it is |
| --- | --- | --- |
| `native/src/framerow.rs` | 145 | pandas row: lz4, widening, and the Arrow buffers of the `str` columns |
| `native/src/ipcrow.rs` | 590 | polars row: Arrow IPC parser, lz4, Arrow C stream export |
| `native/src/lib.rs` | +128 | the bindings `frame_row_decode` and `ipc_row_read` |
| `tools/perf/nemea_native_row.py` | 566 | value check, kernel times, per-lap split, A/B of the flows |
| `tests/unit/test_nemea_nf7.py` | 126 | tests; they skip until an installed `tif1-native` has the two functions |

No new crate. The pandas call takes the GIL once in the middle: the header of a row is a pickle inside the
compressed part, and only Python reads it.

The per-lap split stays in Python. A lap is a set of numpy views, pandas blocks and one frame, and all of
them are Python objects, so no call can build them without the GIL. I measured the limit instead of writing it.

## Measurements

All times are from the sandbox (4 cores, healthy memory), 24 December 2026, 2025 Bahrain race, 20 rows, 1,128
laps, against `control_nohuge`. Fresh process per run, 8 interleaved pairs, medians in ms. "Phase" is the flow
alone, after `get_session` and `laps`. "Pool" is the control with one argument added: `_decode_str` takes its
strings from pyarrow's system pool (NF3 has this fix). Pairs won are against the control.

| Flow | control | pool | native | limit | wall control | wall pool | wall native |
| --- | --- | --- | --- | --- | --- | --- | --- |
| pandas `fetch_all` | 65.0 | 59.4 (5/8) | 58.6 (6/8) | 23.2 | 317 | 320 (4/8) | 305 (6/8) |
| pandas `car_data`, all drivers | 168.6 | 166.5 (4/8) | 163.8 (6/8) | 90.7 | 422 | 423 (3/8) | 432 (4/8) |
| pandas `car_data`, one driver | 15.4 | 15.4 (5/8) | 16.0 (2/8) | 7.6 | 267 | 284 (5/8) | 277 (3/8) |
| polars `fetch_all` | 57.8 | - | 60.1 (4/8) | 14.6 | 199 | - | 197 (4/8) |
| polars `car_data`, all drivers | 177.6 | - | 164.0 (7/8) | 70.1 | 321 | - | 303 (7/8) |
| polars `car_data`, one driver | 10.7 | - | 10.0 (7/8) | 5.0 | 141 | - | 136 (6/8) |

"Limit" has rows and strings ready before the timer starts. It is a bound, not a target: a native call would
still pay for fresh memory. In `fetch_all` it also skips the read from SQLite. In `car_data` the polars rows
and the first pandas rows are still read there, so that read is inside their limit.

A second run on the sandbox (10:40 IST) for the two claims under 10%. "Same" is an unchanged second copy of the
base (A/A). Pairs won are against the base of the row.

| Flow | base | same | native | wall base | wall same | wall native |
| --- | --- | --- | --- | --- | --- | --- |
| polars `car_data`, all drivers, 8 pairs, base = control | 166.5 | 164.6 (4/8) | 151.6 (6/8) | 297 | 294 (4/8) | 280 (7/8) |
| pandas `fetch_all`, 12 pairs, base = pool | 47.9 | control 48.9 (8/12) | 47.4 (9/12) | 288 | control 283 (9/12) | 288 (5/12) |

In the pandas row "same" is the control without the pool fix, so that row compares native with pool and is not an
A/A.

- The polars gain on `car_data` of every driver is real: 14 to 15 ms, about 0.7 ms per row, 5.5 to 5.7% of the wall in
  both runs, while the A/A moves 1%.
- On pandas, native and pool differ by 0.5 ms and the wall does not move. The gain of the pool fix itself does not
  repeat here either: on healthy memory it is noise. It matters on fragmented memory (see the laptop probe).

Decoder alone, 20 rows, warm process (median ms):

| Threads | pandas: Python | pandas: native | polars: its reader | polars: native |
| --- | --- | --- | --- | --- |
| 1 | 23.4 | 21.1 | 47.9 | 46.4 |
| 4 | 9.5 | 7.3 | 14.1 | 15.7 |
| 8 | 9.2 | 6.6 | 16.0 | 15.3 |

Per-lap split: 1,128 pandas lap frames take 8.8 ms, and 3.7 ms of that is inside numpy and pandas calls that
C code would make too. A native split could save at most 5.1 ms (1.6% of the wall), with the GIL held, and it
would copy pandas' private constructors into Rust.

Where the time goes, pandas `fetch_all` (65 ms): 23 ms are Python objects, the index query and the memo, which
no decoder touches. 42 ms are the read, lz4, widening, strings and fresh memory. The native call removes 6 of
them in the first run, and the pool fix alone removes 5 to 6. In the second run they differ by 0.5 ms. So Rust is
worth 1 ms or less more than the Python fix. I did not
measure the parts of the 42 ms one by one. In a warm process the decode of the 20 rows is 9.5 ms on 4 threads,
so I infer that most of the rest is the read of 70 MB and the first touch of about 125 MB of memory. Rust pays
for both too.

Why the gain is small: Python was already calling C for all of it. pyarrow decompresses and numpy widens
without the GIL, and polars' reader scales with threads. There was little interpreter time between the calls.

### Same values

- pandas: 40 rows (race and qualifying), 1,405 laps, 45 layout groups, 40 `str` columns, 109,248 nulls. Every
  stored byte is equal (alignment padding is not compared), and so are all lap frames and merged frames:
  class, columns, block layout, dtypes, bits. 9 of 9 damaged rows raise `ValueError`.
- polars: 40 rows: schema, one chunk, categories, 211,728 nulls, float bits. Of 320 damaged streams 121 are
  refused, 13 read unchanged and 186 read with another value. polars' own reader accepts those 186 too (the
  rows have no checksum). No crash.
- Tests: with the prototype installed on the path 153 pass (the new file, the native decoder, the huge-page rows and the
  columnar files); without it the new file skips. `native/tests/smoke.py` passes. Not run: the whole unit suite, the parity digest and `ty` (no file in `src/` changed).

### Laptop, probes only (not final numbers)

On the laptop, with fragmented memory, pyarrow's default pool made `frame_codec._decode_str` stall: 54-81 ms for
20 rows against 12-19 ms with `memory_pool=pa.system_memory_pool()` (3 of 3 runs each). That is a Python fix
of one argument, and NF3 has it already. It is worth more there than the whole native call.

## Code size

| | main | with the prototype |
| --- | --- | --- |
| Rust lines in `native/src` | 2,837 | 3,699 |
| extension, stripped | 655 KB | 740 KB (+13%) |
| the same, gzip | 316 KB | 354 KB |

The Python decoders must stay for Pyodide, for old `tif1-native` versions and for rows the native code refuses.
So this adds code and removes none, and both decoders have to change together when the row format changes.

## What a release of `tif1-native` needs

State on PyPI (checked today): 0.2.0 and 0.2.1, both with macOS wheels. The crate in `native/` is 0.3.0 and
not released. It already waits with the `tel.v2` kernels, so a release is needed for those anyway.

1. **The workflow cannot publish today.** In `native.yml` the job `publish` needs `test`, and `test` needs
   `macos`. Without macOS runners nothing is uploaded. Remove the `macos` job, its name in `needs`, and
   `macos-latest` from the test matrix.
2. **Do not upload the sdist, or limit the version for macOS.** See the next section.
3. Start the workflow by hand with `testpypi`, then `pypi`. Then raise the lock and the lower bound in
   `pyproject.toml`, and run the CI job `native`.

### macOS users

They keep what they have: 0.2.1 has a macOS wheel (arm64 and x86_64), and tif1 uses the Python decoder for
every function that 0.2.1 lacks. They do lose something on cold loads: tif1 asks for the `tel.v2` files only when
every kernel of 0.3.0 is installed. Once those files are published, Mac users still download one JSON per lap.

There is one trap. `pyproject.toml` asks for `tif1-native>=0.2.1,<0.4` on macOS too. I tried the case with a
made-up package in a local folder (0.2.1 with a wheel for this platform, 0.3.0 without one):

| 0.3.0 has | `uv pip install` picks | `pip install` picks |
| --- | --- | --- |
| an sdist | 0.3.0, a source build | 0.3.0, a source build (it stopped there: my folder had no build tools) |
| no sdist | 0.2.1, the wheel | 0.2.1, the wheel |

So with an sdist, `pip install tif1` on a Mac needs Rust and a C compiler, or fails. The published tif1 0.11.3
asks for `<0.3` and is safe. Options:

- **Recommended:** two requirement lines in the next tif1: `>=0.2.1,<0.3` for `darwin`, `>=0.2.1,<0.4` for Linux
  and Windows. It is safe with or without an sdist, and it keeps `uv.lock` clear. `test_pyproject_markers.py`
  and the comment about the wheel matrix need the same change.
- No sdist for 0.3.0. It also works, but Linux on other processors loses the source build.
- Build the macOS wheel on Linux with `maturin build --zig --target universal2-apple-darwin`. It is free. maturin's
  guide says that targets other than Linux may work but are not tested regularly
  (https://www.maturin.rs/distribution.html#use-zig). I did not try it, and nobody could test the wheel
  without a Mac.

This matters for the 0.3.0 release of the `tel.v2` kernels even if the prototype is dropped.

## Verdict: REJECT for now

- pandas: after NF3's pool fix the native call is worth about 1 ms of `fetch_all`, about 3 ms of 167 in the
  `car_data` loop and nothing for one driver. The wall does not move. That fails the win rule of the brief.
- polars: `car_data` of every driver passes the win rule of the brief twice (wall 321 -> 303 and 297 -> 280 ms, 7 of 8
  pairs each). `fetch_all` gains nothing. The decoder alone explains only 1.5 of the 14 ms (table above). One
  allocation per row instead of one per buffer in a fresh process may explain the rest; I did not measure that. It
  needs 590 lines with an unsafe C interface, a release and a second decoder, so I do not recommend it on its
  own. It can go along if 0.3.0 is released anyway.
- The larger parts are elsewhere. With a decoder that costs nothing, `car_data` of every driver still takes 91 ms on
  pandas and 70 on polars: Python objects, the lap join and part of the SQLite read. A smaller stored row or fewer
  bytes per script would cut more than a faster decoder.

When to look again: if a 0.3.0 release is made anyway, `ipc_row_read` is the only part with a gain that repeats
(about 0.7 ms per polars row that is read alone). If the row format changes, put the header in front of the
compressed part, so that a native reader needs no Python in the middle.

## Answers to REVIEW.md

- Sandbox: all tables of times, the last value check, the tests and the lint ran there through `box_run.py`.
- Laptop: the two builds of the extension ran before the stop at 09:46 IST. A few small probes (a value check and
  some flow runs) ran at 09:49 IST, before I had read the note. No table uses them, and the value check ran again
  on the sandbox. The `_decode_str` stall is a laptop probe and is marked as one.
- My sandbox jobs that were cancelled at 09:54 IST were sent again. No job waits for a low load, and no timing was
  repeated because of its load.

## Changelog text

None.

## Notes for the integrator

- Merge nothing into `src/`. Keep `tools/perf/nemea_native_row.py` and this report. Keep the Rust files and the test only if you
  want them in 0.3.0: without them the script's `check`, `kernel` and `native` arms have no extension to load.
- No overlap with other workers: only `native/`, one new tool and one new test.
- The macOS requirement and `native.yml` are the owner's decision. I changed neither.
- To build again: `cargo build --release --offline --locked --manifest-path native/Cargo.toml`, copy
  `libtif1_native.so` to a file ending in `.so`, and pass it as `--so`.

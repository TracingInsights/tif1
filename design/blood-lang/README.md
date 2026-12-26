# Blood instead of Rust for tif1's native code?

**Answer: no.** 26 December 2026, Blood 0.0.23 against rustc 1.99.0, on the sandbox only. Blood gives the same bits as Rust
and is almost as fast, but no part passes the 5% rule once the same idea is written in both languages. Its best case is its zstd
decoder, 3% ahead of the best Rust one when nobody copies the result out. Both compile through LLVM. It also cannot build the
wheels that `tif1-native` ships.

| Date | Decision | Reasons |
| --- | --- | --- |
| 26 December 2026 | Try Blood (https://blood-lang.org/) in place of Rust, on the sandbox only, everything under test written in Blood and no C | The owner asked whether it makes the native code faster |
| 26 December 2026 | Keep Rust | The numbers below and the missing platforms |
| 26 December 2026 | Fix the two faults in `tif1-native` and add the faster methods there, keep only what helps inside the package. The owner said yes | "What the trial found for the Rust crate" below |

## Result

2025 Bahrain race, one thread, median ms, best arm of each language with the same method, AVX2 builds:

| Part | Shipped today | Best Rust | Best Blood | Blood against Rust |
| --- | ---: | ---: | ---: | --- |
| Predictions of `tel.v3` (`kernels.md`) | 97.0 | 79.1 | 81.5 | 3% slower |
| Lap JSON (`json.md`) | 259.6 | 157.4 | 157.4 | equal |
| Byte work of `tel.v3` (`planes.md`) | 20.7 | 12.5 | 13.1 | 5% slower |
| LZ4, pandas rows (`lz4.md`) | 11.9 | 11.9 | 12.7 | 6% slower |
| zstd, one call per file (`planes.md`, best ms) | 12.2 (C) | 11.4 | 12.9 | 13% slower |

The first port of a part was sometimes faster than Rust (predictions 6%, JSON 9% with the float parser of its library). Each
time the gain was a method, and Rust gained as much from it.

I rebuilt every part and ran the bit checks and timings a second time: 0 differences on the real inputs, the same order, and
Blood against the best Rust at 1% slower (predictions), 1 to 2% (JSON), 5% (byte work), 6% (LZ4).

## Why it could not ship anyway

- No shared library for musl Linux, experimental Windows, macOS 15.0 or newer (14.4 at the lowest), no tested Intel Mac build.
- "Early pre-alpha", no backward compatibility before 1.0, and the ownership checker still accepts some unsafe programs. This
  code reads downloaded bytes.

Look again when Blood has a stable release and a musl shared library. Speed alone is no reason to.

## What the trial found for the Rust crate

Done in `tif1-native` 0.4.1 (`native/`, on PyPI since 26 December 2026). Whole 2025 Bahrain race, one thread, median of 15 rounds,
published 0.4.0 against the new build in one process (`tools/perf/native_ab.py`); the same build timed twice differs by up to 0.5%:

| Change | Before | After | Kept |
| --- | ---: | ---: | --- |
| Lap JSON: numbers in one pass (`number.rs`) | 259.3 ms | 174.5 ms | yes |
| `tel.v3` files: spline solved in one vector, carried values | 142.5 ms | 138.1 ms | yes |
| `tel.v3` files: `gather` in one pass over the byte planes (earlier run) | 125.0 ms | 124.1 ms | no: 1 ms slower without the spline change |

- The number reader uses 64-bit integer arithmetic, not the SSE2 code of the trial. It is as fast (160 ms before the
  memory change below, against 162 ms) and is the same code on arm64.
- Fault, fixed: `decode_telemetry` had no depth limit. Objects nested 100,000 deep ended the process with SIGSEGV. More than 64
  levels are a `ValueError` now, and tif1 reads such a payload with its JSON library: 1,000 levels decode, 100,000 levels raise
  `RecursionError` (`tools/perf/blood/native_through_tif1.py`).
- Fault, fixed: `lz4_frame_decompress_into` could change bytes behind the content, inside `dst`, for a frame without a content
  size. No load calls it since Nemea NM1.
- `tools/perf/blood/native_bugs.py` shows both faults on 0.4.0. `native/tests/smoke.py` checks both on every wheel.
- Same bits as 0.4.0 on every lap JSON (1,405) and `tel.v3` file (153) of the race and the qualifying, 200,000 number tokens,
  100,000 changed documents and 960 damaged files per session.

A whole tif1 script gains next to nothing. Cold runs of the 2025 Bahrain race on pandas from a local CDN (1 Gbit/s, 5 ms), 0.4.0
against the final 0.4.1, median ms of the read, 8 pairs:

| Script | Files | 0.4.0 | 0.4.1 | Pairs won |
| --- | --- | ---: | ---: | --- |
| Telemetry of the whole race | `tel.v3` | 336 | 317 | 5 of 8 |
| Telemetry of one driver | `tel.v3` | 56 | 58 | 3 of 8 |
| Telemetry of the whole race | lap JSON | 2189 | 2122 | 6 of 8 |
| Telemetry of one driver | lap JSON | 134 | 126 | 6 of 8 |

With the `tel.v3` files, which tif1 reads for the seasons 2018 to 2026, there is no measurable change. With the lap JSON it may be
3 to 6%, but 8 pairs do not prove it. The decode runs in several threads beside the download.

Memory: a channel gets room for as many samples as the one before it. All laps of the race, decoded and kept, take 110 MB
instead of 143 MB. This costs 3% of the decoder's time (169 to 175 ms).

AVX2 wheels are not worth it: 1% for the JSON, 3% for the predictions, 7 ms per race for the byte work.

## Files

- `BRIEF.md`: the question, the decision rule (written before any measurement) and how to run.
- `kernels.md`, `lz4.md`, `json.md`, `planes.md`: one report per part, with what was not verified.
- `tools/perf/blood/`: `setup_box.sh` installs the compiler on the sandbox, `gate.sh`, `gate.py` and `hello` check that
  Python can call a Blood library, `clock_check.py` checks the clocks, one folder per part holds the ports.

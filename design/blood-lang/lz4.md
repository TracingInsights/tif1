# Blood against Rust: the LZ4 frame decoder (`native/src/lz4.rs`)

26 December 2026, Blood 0.0.23, sandbox (AMD EPYC, 4 cores). Code and harness: `tools/perf/blood/lz4/`.

## Verdict

**Blood does not win.** On the pandas rows, the ones `lz4.rs` was written for, the shipped Rust (over the C library
liblz4) is the fastest arm. Blood takes 6% (AVX2) to 8% (any x86-64) more time, and lost 10 of 10 rounds. The best
version I saw on the way was 1% behind at AVX2 and lost 4 of 4 rounds (see Why).
On the polars rows the loop I wrote in Blood takes 8% less time than liblz4 at the same CPU level, but the same loop
in Rust is 4% to 5% faster than Blood. That gain comes from the algorithm, not from the language.

Two facts matter more than this result:

- **No warm load runs `lz4.rs` today.** The task text says it does. Since Nemea NM1, pyarrow's codec decodes the
  pandas rows and polars decodes its own rows. Only the tests and probes call `lz4_frame_decompress_into`
  (`src/tif1/core_utils/json_utils.py:96`). A faster decoder there changes no load.
- If it were used, the difference would be small: all 20 rows of the race, one thread, new buffers, median: Rust
  12.9 ms, pyarrow (what tif1 runs) 13.1 ms, Blood 13.5 ms. That is 0.03 ms per driver between Rust and Blood.

## Arms

One thread, buffers used again, 10 rounds, arms interleaved call by call, best of 4 per row. The time is the median
of the rounds. "Share" is against the best Rust arm of that tier (`rust`; `port-v3`). The last column counts the
rounds in which the arm was faster than that arm.

| Arm | Pandas rows, 95.0 MB | GB/s | Share | Polars rows, 159.2 MB | GB/s | Share | Rounds faster |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `rust` (as shipped, liblz4) | 11.92 ms | 7.97 | 100.0% | 29.70 ms | 5.36 | 115.0% | - / 0 |
| `rust-again` (A/A) | 11.94 ms | 7.96 | 100.2% | 29.91 ms | 5.32 | 115.8% | 5 / 0 |
| `rust-v3` | 11.92 ms | 7.97 | 100.0% | 29.22 ms | 5.45 | 113.1% | 2 / 0 |
| `rust-clang` (`lz4.c` built by Blood's Clang) | 12.05 ms | 7.88 | 101.1% | 29.13 ms | 5.47 | 112.8% | 0 / 0 |
| `rust-clang-v3` | 12.34 ms | 7.70 | 103.5% | 29.54 ms | 5.39 | 114.3% | 0 / 0 |
| `port` (Blood's loop in Rust) | 12.70 ms | 7.48 | 106.6% | 25.94 ms | 6.14 | 100.4% | 0 / 6 |
| `port-v3` | 12.72 ms | 7.47 | 106.7% | 25.83 ms | 6.16 | 100.0% | 0 / - |
| **`blood-v3`** | 12.66 ms | 7.50 | **106.2%** | 26.96 ms | 5.90 | **104.4%** | 0 / 0 |
| **`blood`** (generic CPU) | 12.85 ms | 7.39 | **107.8%** | 27.21 ms | 5.85 | **105.3%** | 0 / 0 |
| `bloodpkg-v3` (Blood's own `pkg/lz4`) | 13.09 ms | 7.25 | 109.8% | 27.41 ms | 5.81 | 106.1% | 0 / 0 |
| `bloodpkg` | 14.22 ms | 6.68 | 119.3% | 28.70 ms | 5.55 | 111.1% | 0 / 0 |
| `flex_safe` (lz4_flex 1.0.0) | 18.30 ms | 5.19 | 153.5% | 30.92 ms | 5.15 | 119.7% | 0 / 0 |
| `flex_unsafe` (lz4_flex 0.14.2) | 19.29 ms | 4.92 | 161.8% | 50.99 ms | 3.12 | 197.4% | 0 / 0 |

- lz4_flex 1.0.0 (25 December 2026) has no unsafe code any more, so the unsafe arm is the version before it. Both get
  the history as an external dictionary, the only way its public block functions take it. AVX2 changes neither by
  more than 5%.
- 4 threads: 4.7 to 6.0 ms for the pandas rows with `rust`, `port` and `blood`. The A/A pair differs by 11% there, so
  that run ranks none of these arms.
- The clocks are right (`clock_check.py`: Blood 96 GB/s, numpy 92 to 98 GB/s for the same work).
- Blood's project claims 0.94x of liblz4 for `pkg/lz4`. I measure 0.91x on these rows.
- For the Rust crate: `x86-64-v3` brings nothing (0% and 2%). `port` takes 13% less time than liblz4 on the polars
  rows and 7% more on the pandas rows, but polars rows never go through `lz4.rs`: nothing to change today.

## Why

- In the same loop, Blood and Rust are equal on the pandas rows, and Rust is 4% to 5% faster on the polars rows. I did
  not find the cause of that gap.
- About a fifth of the pandas output is stored blocks (plain copies). Why liblz4's loop stays
  ahead on the rest is not established: the sequences are about 26 bytes long in both tiers.
- What made the Blood port faster (from 14% to 6% behind): loops whose conditions let the compiler prove every
  access, long literals copied inside the loop, the library's bulk copy for stored blocks, and no byte shuffles (the
  generic CPU has none and was 27% behind with them). At AVX2 the version with shuffles was the faster one: 101.3% of
  Rust on the pandas rows, 4 rounds. I did not keep a second loop for it, nor write it in Rust.
- Likely cause of the gain on the polars rows: 35% of the output is in matches above 273 bytes, and liblz4 copies a
  short period in steps that wait for each other. The new loop doubles the period first.

## Equal bits

All 15 arms gave the same bytes, the same length and no trap on every frame, compared with python-lz4 and with the
installed `tif1_native` 0.4.0:

- the 40 pandas rows of the race and of the qualifying (one frame each, 143 MB, linked blocks, size in the header);
- the 1,045 frames of the 40 polars rows (240 MB, linked blocks, no size);
- 256 frames made from the pandas contents with python-lz4: linked and independent blocks, 64 KB, 256 KB, 1 MB and
  4 MB, with and without the size.

Each frame went into a buffer of the exact size and into one with 4,096 bytes more. Nothing was written past the
content.

## Damaged input

309,101 inputs against the shipped Rust code on the final build: frames cut short, bytes changed or put in, made-up
blocks near the rules for the end of a block, linked and independent, `dst` too small and too large, and whole rows
with damage. Rust accepted 66,601 and refused the rest. `blood`, `blood-v3`, `port` and `port-v3` gave the same answer
(length, or one of the three refusals) and the same bytes every time: 0 differences, 0 traps, no write outside `dst`.
The trap code itself was tested: a null source gives code 9, the next good call 0.
An earlier run found one rule I had missed (4 of 209,402 inputs); it is in the port now.

- The stock `pkg/lz4` and lz4_flex gave another answer than liblz4 on 10,382 inputs (3.4%). By its source, `pkg/lz4`
  refuses the offset 0, which liblz4 decodes as zeros, and accepts blocks that break liblz4's rules for the end of a
  block. That is why the arm `blood` has its own rules.
- **Found in the shipped Rust code:** a frame without a content size whose last block is very short, after a
  compressed one, leaves changed bytes past the content. The comment in `lz4.rs` says that never happens: only
  the last block goes through the scratch buffer. The bytes stay inside `dst`, and the length and the content are
  right. The rows tif1 writes for pandas carry their size and are not affected. The Blood port does not do it: its
  fast loop stops 96 input bytes before the end of a block and the rest is copied exactly. Checked with the installed
  wheel (45 bytes, content 38, one byte changed):
  `04224d184040c019000000fe00a8eee28c22753c3373b5f1dd8cbbb4070053c4596a7f80010000000000000000`

## Compiler

- No compiler bug and no missing feature stopped the port. It passed `blood check` at the first try.
- `--opt 3` and `--lto thin` build the same library, byte for byte, as `--release` alone.
- No `vfmadd` in any library. No bounds check is left in the fast loop (`blood profile --static`: 0 trap calls).
- Conditions that are always true have to be repeated in a loop before the compiler drops the check.

| | Blood | Rust with liblz4 |
| --- | --- | --- |
| Build | 0.4 to 1.3 s | 2 s; 6 to 8 s when `lz4.c` is compiled too |
| Library, as built | 108 KB | 350 KB |
| Lines | 347, plus the copy helpers of `pkg/lz4` | 208, plus liblz4 in C |

## Not verified

- Only one CPU (AMD, in a virtual machine). No Intel, no ARM, no macOS, no Windows.
- The "new buffers" cost only about 0.6 ms more than the used ones, so the allocator probably gave the same memory
  back. The page faults of a real first load are then not in those times.
- No timing inside a real tif1 load, because no load calls this decoder.
- The version with shuffles: not timed on the polars rows, and its source is not kept.

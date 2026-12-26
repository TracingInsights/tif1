# planes: byte work of the `tel.v3` decoder and zstd, Blood against Rust

26 December 2026, Blood 0.0.23, rustc 1.99.0, sandbox (4 CPUs, AMD EPYC). Code: `tools/perf/blood/planes/`.

## Verdict
**Blood does not win.** Both jobs give the same bits as Rust on every real input.
- Byte work: equal within 2 to 3% when the code is the same, with Rust ahead in every total (Blood 21.1 against 20.6 ms,
  AVX2 14.3 against 14.0 ms for a whole race). With a better loop in both languages Rust leads by 5 to 6%.
- zstd: Blood's decoder is good, about 5 times faster than ruzstd. It takes 6% more time than the C libzstd that tif1 uses
  today, and 13% more than the best Rust decoder, structured-zstd (18% and 23% without AVX2). A caller that can use Blood's own
  buffer saves a copy: then Blood with AVX2 is 3% faster than structured-zstd, under the 5% that the rule asks for.

## 1. Byte work of `native/src/telfile.rs`
119 files of the 2025 Bahrain race, 9,218 steps, 40.8 MB of buffers. A step is one call of the shipped code: `buffer`
(`gather`, `undelta`) with `to_i64`, `ints_to_f64`, `floats`, `residuals` or `unpack`, or `split_rows` with two `scatter`.
Every step has a `Vec` of its own, as in `telfile.rs`. One `ctypes` call per file, the arms take turns file by file, a
round is the sum over the files of the best of three calls. One thread, 10 rounds, ms for the race:

| Arm | best | median | share of the Rust arm of its CPU level | 5% faster in |
| --- | --- | --- | --- | --- |
| rust (ships today) | 20.57 | 20.65 | 1 | |
| blood | 21.07 | 21.17 | 1.025 | 0/10 |
| rust-once | **16.67** | 16.76 | 0.811 | 10/10 |
| blood-once | 17.72 | 17.80 | 0.861 (1.06 of rust-once) | 10/10, 0/10 against rust-once |
| rust-v3 | 14.04 | 14.16 | 1 | |
| rust-v3 again (A/A) | 14.00 | 14.14 | 0.997 | 0/10 |
| blood-v3 | 14.34 | 14.45 | 1.022 | 0/10 |
| rust-once-v3 | **12.42** | 12.46 | 0.881 | 10/10 |
| blood-once-v3 | 13.06 | 13.10 | 0.926 (1.05 of rust-once-v3) | 10/10, 0/10 against rust-once-v3 |

With 4 Python threads (8 rounds) the sum of the call times stays within 2% of these numbers for every arm.
`once` is another algorithm, not another language: `gather` reads all byte planes in one pass (the shipped code makes one per
plane). In Rust it also has `split_rows` over bytes.

Loop by loop, into memory that is there already (best ms for the race):

| Loop | rust | blood | rust-v3 | blood-v3 |
| --- | --- | --- | --- | --- |
| `gather`, 1 / 2 / 4 / 8 planes | 1.02 / 2.19 / 2.24 / 3.29 | 1.02 / 2.26 / 2.30 / 3.34 | 0.48 / 1.09 / 1.16 / 1.39 | 0.48 / 1.10 / 1.16 / 1.39 |
| one pass, 2 / 4 / 8 planes | 1.22 / 1.26 / 1.79 | 1.23 / 1.25 / 1.84 | 0.49 / 0.53 / 0.80 | 0.50 / 0.54 / 0.82 |
| `gather` + `undelta` | 4.65 | 4.68 | 3.61 | 3.62 |
| `to_i64` | 0.89 | 0.89 | 0.56 | 0.56 |
| `ints_to_f64` | 0.56 | 0.93 | 0.61 | 0.61 |
| `unpack` | 1.63 | 2.07 | 1.34 | 1.37 |
| `split_rows` as shipped (`bool`) | 3.24 | 3.04 | 3.29 | 3.02 |
| `split_rows` over bytes | 2.92 | 3.00 | 2.92 | 3.00 |
| `scatter` | 0.80 | 0.79 | 0.80 | 0.78 |

Blood is 6 to 8% faster in one loop, `split_rows`, in 10 of 10 rounds. The Blood port reads the mask as bytes and counts with
`1 - m`. The same two changes in Rust make Rust 2 to 3% faster than Blood, so this is not the language.
Single loops move between builds (Blood's `split_rows` without AVX2 took 4.48 ms in the build before, its `ints_to_f64` 0.68), so
the verdict rests on the totals, which stayed between 1.00 and 1.04 of Rust in four builds.

## 2. zstd
119 frames, 6.16 MB to 41.8 MB, 10 rounds, best ms for the race. `libzstd` is what tif1 uses today: the C library 1.5.7 in
`zstandard` 0.25.0. "Per file" is one call per file: libzstd keeps its context between the calls, the others start new.
"One call" decodes all files with the state reused.

| Arm | per file | MB/s | share of libzstd | one call |
| --- | --- | --- | --- | --- |
| libzstd (ships today) | 12.15 | 3,440 | 1 | 15.95 (23.75 when all outputs are kept) |
| blood / blood-v3 | 14.32 / 12.85 | 2,917 / 3,253 | 1.18 / 1.06 | 19.73 / 17.70 |
| the same without the copy out | 12.68 / 11.04 | 3,295 / 3,784 | 1.04 / 0.91 | 18.01 / 16.33 |
| ruzstd 0.9.1, rust / v3 | 66.57 / 64.93 | 628 / 643 | 5.5 / 5.3 | 62.46 / 61.18 |
| structured-zstd 0.5.0, rust / v3 | 11.68 / 11.37 | 3,578 / 3,676 | 0.96 / 0.94 | 15.90 / 15.87 |
| libzstd-rs 0.0.1-pre.2, rust / v3 | 13.17 / 13.78 | 3,173 / 3,031 | 1.08 / 1.13 | 17.82 / 18.27 |

A/A (ruzstd-v3 twice): 0.993. Four threads give the same order. Blood returns a `Vec`, so the export copies the content to
the caller's buffer; the Rust arms write there directly. structured-zstd is a tuned fork of ruzstd, libzstd-rs is libzstd
translated to Rust. Both use some assembly and pick their kernels at run time. Blood's decoder has no assembly.

## Equal bits
- Clocks: `clock_check.py` gives 45 us for `a * b + c` in Blood and in numpy, the same on three clocks.
- Rows: every one of the 9,218 steps, in every arm and variant, equals the numpy decoder of the tree (`_buffer`,
  `numpy.unpackbits`). The harness stops when a buffer of a file has no step, and the buffers cover each file body without a
  gap. The Rust arm was also run through the shipped `buffer` with its JSON descriptor: same bytes.
- zstd: 119 of 119 frames give the same bytes in every arm. No `vfmadd` in any of the four libraries.

## Bad input
- Rows: 2,632 broken plans and bodies (negative, huge and overflowing offsets and counts, unknown types and delta orders,
  bodies cut at 0, 1, 7, half and all but one byte, 200 flipped bits). Blood and Rust take the same 1,647, with the same bytes,
  and refuse the same rest. No trap, no crash.
- zstd: 1,687 frames (cut, one flipped bit, bytes changed near the start, junk behind, two frames, too little room, noise), each
  library in a process of its own. No trap, no crash, no hang, and two arms that both take a frame give the same bytes.

| Arm | frames taken | with other content than before the damage |
| --- | --- | --- |
| blood, structured-zstd | 356 | 334 |
| ruzstd | 358 | 334 |
| libzstd, libzstd-rs | 440 | 418 |

- All changed content came from frames without a checksum, as `tel.v3` files are. Of those, Blood, ruzstd and structured-zstd
  refuse 84 that libzstd and libzstd-rs take.
- Junk behind a frame: `zstandard` takes the frame, the others refuse. Two frames: it stops after the first, the others go on.

## Notes on Blood
- No compiler bug met. The port has 0 traps on real input.
- `Vec.from_fn` pushes one value at a time, so it is slower than `Vec.filled` and a loop. There is no way to make a `Vec<u64>` of
  a given length without filling it first. Probably the reason why `buffer` with a new `Vec` is 6% slower: Rust collects.
- `--release` already means `--opt 3 --lto thin`: with them the file is the same byte for byte. `--opt 0`, `--opt 2` and
  `--lto off` each give another file (`flags.sh`), so the flags do work. The library has no symbols for `objdump`.

| | Blood | Rust |
| --- | --- | --- |
| build, one CPU level | 0.7 to 2.9 s | 10 to 12 s (54 s the first time), 2.7 s without the two fast zstd crates |
| library | 234 to 239 KB | 1.29 to 1.40 MB with three zstd crates, 419 to 425 KB with ruzstd alone |
| lines | 400 (`planes.blood`), decoder from the standard library | 453 (`lib.rs`), which includes the shipped `telfile.rs` |

## Findings for tif1, not for Blood
1. `gather` in one pass over the planes (and `split_rows` over bytes) saves 3.9 ms of 20.6 per race in the build that ships,
   out of about 128 ms for the whole decode. Small, simple Rust, same bits on all files. Not tried inside `tif1-native`.
2. An `x86-64-v3` build of the byte work takes 14.0 instead of 20.6 ms. structured-zstd would save 0.5 to 0.8 ms: not worth a dependency.
3. The `tel.v3` frames have no content checksum. With one, no decoder gave changed content for a damaged frame (0 cases); without
   one, libzstd did 418 times. HTTPS protects the download today, so this is an option, not a fault.

## Not verified
- One sandbox CPU type. Nothing on ARM, macOS or Windows, nothing inside `tif1-native` itself.
- Steps left out: the `scatter` of `rest` and anchor values, whose rows need the predictions, and the JSON header.
- structured-zstd and libzstd-rs (a pre-release) were not reviewed. Only frames as tif1 writes them were decoded: no
  dictionaries, streams or other levels.

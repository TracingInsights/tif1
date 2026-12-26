# Blood against Rust: the prediction kernels (`native/src/telcols.rs`)

26 December 2026, Blood 0.0.23, rustc 1.99.0 (LLVM 23.1), Clang 21.1 behind Blood, instabox sandbox (4 cores, AMD EPYC).
Code: `tools/perf/blood/kernels/` (`kernels.blood`, `rust/`, `build.sh`, `bench.py`).

## Verdict

**Blood does not win. With the same tuning ideas in both languages they are close, and the best Rust arm is ahead.**

- The plain port has equal bits and beats the shipped Rust source by 6% (AVX2) and 1% (generic).
- That lead does not come from the language (rule 4). It is Blood's own allocator against glibc's `malloc` (about 13 vectors
  per lap in `spline`), one value that Rust reads back from memory, and three stack spills. Changed in Rust too, the
  lead is gone: the best Rust arm is 3% (AVX2) to 6% (generic) faster than the best Blood arm.
- With glibc's `malloc` on the Rust side the two tuned versions are equal (Rust 1% ahead call by call, Blood 2% in whole passes).
- **Finding for the crate, not for Blood:** the same operations in a better shape make Rust 12% faster over these kernels
  (generic, as shipped: 97.0 -> 85.0 ms; AVX2: 93.8 -> 80.6). 11.4 of the 12 ms come from `spline` (vectors kept from lap to lap,
  slices, carried values; no `unsafe`). AVX2 alone gives 3%. The shipped `tel_decode_file` will gain less: it builds
  the date part of a spline once for `x`, `y` and `z`, the recorded path once per channel. Not measured there.

## Time

All calls of the race: 20 drivers, 119 files, 2,489 calls, one thread. Arms in random order on each call, best of 3 per
call, 8 rounds. Median ms of a round; share of the best Rust arm of the same CPU level; rounds won against it.

| Arm | ms | share | won |
| --- | ---: | ---: | ---: |
| `rust` (as shipped) | 97.0 | 116.4% | 0/8 |
| `rust` again (A/A) | 97.2 | 116.6% | 0/8 |
| `rust` tuned | 85.0 | 102.0% | 0/8 |
| `rust` tuned + pool allocator | **83.4** | 100% | |
| `blood` | 95.6 | 114.7% | 0/8 |
| `blood` tuned | 88.3 | 105.9% | 0/8 |
| `rust-v3` | 93.8 | 118.5% | 0/8 |
| `rust-v3` again (A/A) | 93.9 | 118.7% | 0/8 |
| `rust-v3` tuned | 80.6 | 101.8% | 0/8 |
| `rust-v3` tuned + pool allocator | **79.1** | 100% | |
| `blood-v3` | 88.4 | 111.7% | 0/8 |
| `blood-v3` again (A/A) | 88.5 | 111.8% | 0/8 |
| `blood-v3` tuned | 81.5 | 103.0% | 0/8 |

A/A differs by 0.1% to 0.2%. An empty call costs 0.16 us, 0.4 ms of each total.

Per kernel, median ms, AVX2 arms:

| Kernel | calls | values | `rust-v3` | `blood-v3` | Rust tuned | Blood tuned |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| apply | 950 | 5,165,649 | 1.25 | 1.27 | = | = |
| interp | 473 | 1,731,496 | 2.65 | 2.40 | 2.37 | 2.74 (worse) |
| integ | 119 | 424,142 | 1.50 | 1.58 | 1.22 | 1.22 |
| ahead | 116 | 408,871 | 1.93 | 2.28 | 1.75 | 1.88 |
| accx | 119 | 864,112 | 1.71 | 1.80 | = | = |
| lateral | 238 | 1,728,224 | 21.07 | 20.64 | = | = |
| spline | 474 | 1,709,201 | 63.65 | 58.47 | 51.28 | 51.94 |

"=": not tuned, the same function. Only the pool allocator changes `accx` (1.50) and `lateral` (20.29) in Rust.

Each arm alone over the whole race, as a decoder works (`bench.py passes`, 32 rounds, A/A 0.5%): `rust-v3` 99.9 ms, tuned 83.5,
tuned + pool **77.2**; `blood-v3` 89.9, tuned 82.1 (106.4%, 0/32). Without the pool allocator tuned Blood is 2% ahead of
tuned Rust; three earlier runs of 8 rounds gave 0% to 7% (two of them with an older form of the Rust chains).

Four Python threads that share the calls, wall time with the copies between calls, 40 rounds: `rust-v3` 38.4 ms (again: 38.6),
tuned + pool 35.6, `blood-v3` 39.2 (again: 38.5), tuned 35.7. Too noisy to rank.

## Where the differences come from (read in the disassembly)

- **Allocator.** Rust with a 40-line free-list allocator (`rust/pool.rs`, for the comparison only: it never gives memory back) and no other change: 93.0 -> 87.6 ms, the plain
  Blood port in the same run 87.7 ms.
- **Forward sweep of the spline.** Blood keeps `diag[i - 1]` in a register. Rust stores it and reads it back, since it cannot
  prove that four `Vec`s do not overlap. A local variable fixes it.
- **Target loop of the spline.** `Vec::push` may grow the vector, so Rust keeps three values on the stack in every row. A
  slice of the right size fixes it.
- **`interp`, `integ`, `ahead`.** Rust sends each value through an integer register. A separate store for the usual row
  (no residual, no NaN) fixes it. In Blood a mask for NaN adds its latency to each row of the chains; a branch fixes it.
- The tuning is not the same to the last line: the separate store is in Rust only, and `interp` of the plain Blood port is faster
  than the tuned one. Both together are at most 0.5 ms of 81.5.
- `kernels.blood` written back in Rust line by line (`rust-v3:m`) is 2% slower than the shipped source, so the text of the port
  was not the advantage.

## Bits and bad inputs

- Real inputs: the arguments and answers of `tif1_native.tel_*` in the column-by-column decoder, all files of the 2025
  Bahrain race. All 2,489 calls give equal bytes in every arm. Rows that a kernel must write were poisoned first.
- No fused multiply-add in any library (searched for every `vfmadd`/`vfmsub`/`vfnm*` form).
- 350,000 small random inputs (three seeds; 150,000 for the last form of the tuned Rust functions): empty and truncated arrays,
  flipped bits, NaN, infinities, -0.0, bad rows, bad lap sizes, unsorted dates and targets, extreme residuals. The same answer, the same reason for each refusal (22% are refused)
  and the same bytes in all arms, also what was written before a refusal. No crash, hang or trap.
- A null pointer with a length and overlapping in/out buffers trap (return 0, code 9). The next call works.
- No memory growth in 400 rounds of calls, 400 short threads and 20,000 traps.

## Blood: what I met

- No compiler bug blocked a function. The first port that compiled had equal bits.
- `--opt 3` and `--lto thin` give the same library as `--release`, byte for byte.
- Every export checks each pointer for overlap and sets up a trap frame. It does not show in the time of a call.
- `if v != v { 0.0 } else { v }` becomes a mask. The only way I found to get a branch is `std.f64.black_box(0.0)`.
- `@cold @inline(never)` is refused as a duplicate. The shift count must have the type of the value.
- Build: 1.5 to 2.9 s for the first arm, 0.8 to 1.2 s for the second. Rust: 2.5 to 3.8 s per arm.
- Library with the plain and the tuned functions: Blood 148 to 152 KB, Rust 383 to 385 KB (its standard library is inside).
- Lines without comments and blank lines: Blood 413 (plain port with its exports), `telcols.rs` 468 (no exports, no tests).
- `%` on `f64` calls `fmod` of the C library, the only such call. It is exact, and `telcols.rs` has the same `%` at the same place.

## Is the clock right

`clock_check.py`: the three clocks agree, numpy runs at 68 to 104 GB/s and Blood's `a * b + c` at 91 GB/s, before and after the library is
loaded. The sandbox's time stayed in step with the laptop's over 18 s of load. A chain of additions takes about 4 ns per row.

## Two mistakes in the harness, both fixed

- A refused build left the old library in place, so a "tuned" arm was the plain one. `build.sh` now deletes it first and stops.
- The order of the arms only turned, so each arm always ran after the same one. The same Blood code then came out 5% apart
  in `spline`. The order is now random and each arm has a library file of its own.

## Not verified

- The effect of the tuned Rust functions in the shipped path (`tel_decode_file`).
- `accx` and `lateral` were not tuned. Why `lateral` is 13% slower than Rust in Blood's generic build was not looked at.
- One CPU type only. No ARM, macOS or Windows.

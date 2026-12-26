# Blood against Rust: the lap JSON decoder

26 December 2026. Part `json`: the `Parser` of `native/src/lib.rs` without pyo3. Code and commands:
`tools/perf/blood/json/README.md`.

## Verdict

**Equal. Blood is not faster than Rust here.** With the same method in both languages the whole race takes 157.5 ms in Blood
and 157.5 ms in Rust (v3), or 163.7 and 162.0 ms (generic CPU). The rule asks for 5%.

With the float parser of Blood's standard library the port beats Rust with `fast-float2` by 9%. That is a better method, not
a faster language: the same method in Rust closed the gap.

The result that matters for tif1 is about the Rust crate: the shipped parser takes 260 ms, the fastest Rust arm 162 ms with
the same bits, for any x86-64 CPU. Of the 98 ms, about 40 come from flat buffers instead of `Vec`s, 21 from the SIMD float
parser and 37 from reading a number in one pass. I did not build it with pyo3, so the gain inside tif1 is not measured.

## Arms

All 1,128 lap payloads of the 2025 Bahrain race: 169.5 MB of JSON, 13.8 million numbers. One thread, 10 rounds, the
arms shuffled lap by lap, same buffers, called with `ctypes`. Sandbox: AMD EPYC (Zen 5), 4 cores. "Share" is the
median against the fastest Rust arm of the same CPU level; "won" is the rounds against that arm.

| Arm | CPU | Best ms | Median ms | MB/s | Share | Won |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Rust `shipped` | generic | 256.8 | 259.6 | 653 | 1.602 | 0/10 |
| Rust `shipped` | v3 | 254.1 | 257.0 | 660 | 1.632 | 0/10 |
| Rust `flat` | generic | 217.8 | 219.6 | 772 | 1.356 | 0/10 |
| Rust `simd` | generic | 197.0 | 199.0 | 852 | 1.228 | 0/10 |
| Rust `simd` | v3 | 195.8 | 198.2 | 855 | 1.259 | 0/10 |
| Rust `direct` | generic | 160.2 | 162.0 | 1046 | 1.000 | - |
| Rust `direct` | v3 | 155.9 | 157.4 | 1077 | 1.000 | - |
| Rust `direct` again (A/A) | v3 | 155.9 | 157.6 | 1075 | 1.001 | 0/10 |
| Blood `std` | generic | 198.4 | 200.5 | 845 | 1.238 | 0/10 |
| Blood `std` | v3 | 194.0 | 196.4 | 863 | 1.247 | 0/10 |
| Blood `pull` | generic | 225.5 | 227.5 | 745 | 1.404 | 0/10 |
| Blood `pull` | v3 | 207.6 | 209.7 | 808 | 1.332 | 0/10 |
| Blood `direct` | generic | 162.1 | 163.7 | 1035 | 1.010 | 0/10 |
| Blood `direct` | v3 | 155.4 | 157.6 | 1076 | 1.001 | 7/10 |
| Blood `direct` again (A/A) | v3 | 155.6 | 157.4 | 1077 | 1.000 | 9/10 |
| `pyo3` | generic | 255.2 | 257.9 | 657 | 1.592 | 0/10 |

What the arms do:

- `shipped`: the shipped parser, unchanged. Its channels are `Vec`s, copied into the flat buffers at the end: one
  `memcpy` per channel that the pyo3 build does not pay. `pyo3` is the installed module, with the numpy arrays.
- `flat`: the same grammar, written straight into the caller's buffers, with `fast-float2`.
- `simd` / `own`: `flat` with a float parser that reads up to 16 digits at once with SSE2 and rounds with
  Eisel-Lemire. The method is the one of Blood's `std.num.parse_f64_bytes`. Written by hand in both languages.
- `std`: the Blood port with `std.num.parse_f64_bytes` itself.
- `direct`: plain numbers in one pass, without looking for the end of the token first. The idea comes from
  `std.json.Pull`, which won on long floats. Written by hand in both languages.
- `pull`: Blood's `std.json.Pull`.

Blood `direct` v3 wins 7 and 9 of 10 rounds, by 0.1%. The A/A arms differ by 0.1%.

Four threads, 60 rounds, median ms: Rust `direct` 46.6 and 46.4 (A/A), v3 46.1 and 45.0; Blood `direct` 45.9 and 46.2, v3
45.1 and 44.8. The gaps are 1 to 3%, the A/A up to 2.5%: equal. In a run of 10 rounds: shipped 67.6, Rust `direct` 47.8.

By kind of channel (v3, every fourth lap, an earlier build): Blood is 5% faster on integers, 2% slower on short and on
long floats, and 1.5 times as fast on the string channel. That channel is 5% of the time. I did not find out why; an
inline byte loop instead of `memcmp` in Rust did not change it.

The `own` arm (hand-written Blood, no one-pass reader) stood 5% behind Rust `simd` in one build and level with it in the
next. The `std` arm moved too (215 to 201 ms), though the edit between them did not touch its code, and Rust `simd` stayed at
202. So a gap of 5% between two builds may be code layout. An arm that runs right after its twin on the same lap is 4 to
5% faster: the arms are shuffled and twins never touch. The rates are believable: 1 GB/s of JSON is about 12 ns per number.

## Equal bits

Every arm except `pull` gives the same table, bits and refusals as the shipped parser on:

- all 1,128 laps (the shipped parser also equals `tif1_native.decode_telemetry` on all of them);
- 1,811 hand-written documents: `None` and `null` before, between and after numbers and strings, escapes, wrong
  escapes, UTF-8 errors, `-0`, leading zeros, `1.`, `-.5`, `1e`, integers around 2^53 and 2^63, up to 500 categories;
- 297,522 number tokens: random doubles, 1 to 29 digits at any place, exact ties between two doubles, subnormals,
  overflow, more than 800 digits. The shipped parser equals Python's `float()` on all of them;
- 60,710 truncated or changed documents, of which the shipped parser refuses 48,161.

No arm crashed, hung or trapped on them. No library holds a `vfmadd`.

`pull` gives the same bits on every lap and on the 285,184 tokens that are strict JSON and finite. Its decisions differ
(1,482 of the changed documents): it refuses leading zeros, `1.`, `-.5`, control characters in strings and `\u+041`, and
takes surrogate pairs. `1e400` is refused after a float and is infinity as a first element.

Two inputs outside the format:

- Output buffers that are too small: Blood traps (code 4) and returns 0. The Rust arms panic and end the process.
- Objects nested 100,000 deep (600 KB): **the shipped `tif1_native.decode_telemetry` ends the Python process with
  SIGSEGV**, and so do the Rust arms and the Blood port, which recurse in the same way. 10,000 deep is fine. `pull`
  refuses them. A depth limit in `parse_object` would fix it. No real payload is deeper than 2.

## Findings for the Rust crate

1. `direct` at the shipped CPU level: 162 ms against 260 ms, and 258 ms for the installed module, which also builds the numpy
   arrays. It needs SSE2, which every x86-64 has; arm64 would need NEON or the token path. In a pyo3 build numpy would have
   to provide the flat buffers.
2. Building for AVX2 (v3) gives the shipped parser 1% and `direct` 3%. It is not worth a second wheel.
3. The nesting crash above.

## Blood: what I met

- No compiler bug blocked a function. The port gave equal bits on its first complete build.
- `--lto thin` and `--opt 3` give the same shared library, byte for byte, as `--release` alone, also with
  `BLOOD_OBJ_CACHE=0`.
- `std.SecureMap.new` needs a service for random numbers, so the category index uses `std.Map`, whose hash has no seed.
  It is used above 32 categories only. A hostile payload could make it slow; Rust's `HashMap` is seeded.
- `blood profile --static` shows 210 spills and 41 `vzeroupper` in the v3 build of the array loop (before `direct`).

Build time without a cache: Blood 3.4 s, Rust 3.5 s. Libraries: Blood 266 KB (it holds the `pull` arm too), Rust 446 KB (four arms).
Code: Blood 545 + 334 lines (`lapjson`, `float`), 228 for `pull`; Rust 460 + 395 (`flat`, `simd`), 529 with the copy. The
table of powers is extra in both.

## Not verified

- One machine and one CPU type. No arm64, macOS or Windows.
- The payloads come from the tif1 cache, wrapped in `{"tel": ...}` as tif1 does. I did not compare them with the
  bytes that the CDN serves.
- The clocks: 20 s of `perf_counter` were 20 s on an outside clock (whole seconds).
- No cycle counts: the sandbox has no `perf`.

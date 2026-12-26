# Blood against Rust: brief for the workers

26 December 2026. Question from the owner: does the Blood language (https://blood-lang.org/, version 0.0.23) make
tif1's native code faster than Rust does? `native/` is the Rust extension `tif1-native` 0.4.0 (3,228 lines, plus
the C library liblz4 inside). Each worker ports one part of it to Blood and measures it. Nothing here ships: the
result is numbers and a verdict.

## Decision rule (written before any measurement)

1. The Blood port gives the same bits as the Rust code on every real input, else it is out, however fast it is.
2. "Blood wins" means: at least 5% faster than the best Rust arm for the same CPU level, and more than twice the
   A/A noise, in at least 6 of 8 interleaved rounds.
3. If Rust built for AVX2 (`x86-64-v3`) beats the Rust that ships today, that is a finding for the Rust crate, not
   a win of Blood. Say it apart.
4. A better algorithm is not a better language. If your Blood port wins through another algorithm or through
   explicit SIMD, write the same idea in Rust too and compare again before you call it.

## What is known

- Shipping it is not possible today, so do not work on that: no shared library for musl Linux, Windows is
  experimental, macOS needs 15.0, the project calls itself early pre-alpha, and its ownership checker is known to
  accept some unsafe programs.
- The ceiling is small. Rust decodes the `tel.v3` files of a whole race in about 128 ms on one thread, out of 2 to
  3 s for a first download. A warm load reads LZ4 rows.
- The language guides are in the compiler (`blood guide`, `blood guide ffi`, `blood guide perf`, `blood guide
  traps`, `blood guide language`, `blood guide ownership`, `blood guide std`) and in
  https://github.com/anomalyco/blood/tree/dev/docs/guide. Read them before you write code: there are no imports, `let`
  is mutable, no `as`, arithmetic traps on overflow, `@overflow(wrap)` per function turns that off.
- `tools/perf/blood/hello` and `gate.py` are a working shared library and its caller. Copy their shape.

## Rules for the port

- **Everything is written in Blood.** No C source, no `c_sources`, no linked C library, no Rust called from Blood.
  Blood's own standard library and its own packages are allowed if they are written in Blood; name them.
- Export plain functions with `@export` (slices are pointer and length). Python calls them with `ctypes`.
- Your files: `tools/perf/blood/<part>/` (Blood package, Rust arm, harness `bench.py`) and your report
  `design/blood-lang/<part>.md`. Touch nothing else in the repository. `native/`, `src/` and `tests/` are read only.
- The Rust arm is a small `cdylib` crate without pyo3 in `tools/perf/blood/<part>/rust/` that takes the real source
  with `#[path = "../../../../../native/src/<file>.rs"]` where possible, else a copy of the functions, and has the
  release profile of `native/Cargo.toml`. Same `ctypes` harness, same buffers, same call shape for every arm.
- Arms: `rust` (as shipped, no target CPU), `rust-v3` (`-C target-cpu=x86-64-v3`), `blood` (`BLOOD_CPU=generic`),
  `blood-v3` (its default), and one arm twice (A/A). Build Blood with `--release`; try `--lto thin` and `--opt 3` too.
- Correct first. Compare output bytes of every arm on every real input. Look for `vfmadd` in the v3 libraries:
  the `tel.v3` format forbids fused multiply-adds. Feed truncated, empty and flipped-byte inputs: no crash, no
  hang, and the same accept or refuse decision as Rust. A trap returns zero to the caller, so read
  `blood_last_trap_code()` after each call.
- Then time: interleave the arms call by call, best and median per round, at least 8 rounds, one thread; then once
  with 4 Python threads. One timing run stays under 90 seconds.
- If Blood is slower, find out why before you give up (`blood profile ENTRY --fn X --asm`, `--static` for the
  checks that are left) and tune the port fairly. Stop after about 90 minutes in total.

## Where things run

Everything that builds or runs goes to the instabox sandbox. **Nothing is installed, built or run on the laptop**:
there you only read, edit and grep.

```bash
cd /run/media/harish/Data/linuxgit/tif1; export TIF1_BOX=tif1ai-tests TIF1_BOX_ROOT=/data/home/nemea/paros
# builds and correctness (two run side by side)
python3 tools/perf/box_run.py --id BL<part> --check --timeout 300 -- '. $R/blood/env.sh; cd tools/perf/blood/<part>; ...'
# timing (has the sandbox to itself)
python3 tools/perf/box_run.py --id BL<part> --timeout 200 -- '. $R/blood/env.sh; ...'
```

- Read the docstring of `box_run.py`. Single quotes matter: `$R`, `$C` (your copy of the tree) are set there. The copy
  is sent again when a file changes, `$C/out` stays: build into it.
- `. $R/blood/env.sh` gives `blood` and `clang`. Python with numpy, polars and tif1-native 0.4.0:
  `$R/venv5/bin/python` (read only). `cargo` is in `/usr/local/bin`; `env.sh` changes `HOME`, so build Rust in a
  separate command or set `CARGO_HOME=$C/out/cargo`.
- Real data: `$R/cache/warm` is a tif1 cache (SQLite) with the 2025 Bahrain race and qualifying: lap JSON payloads and
  LZ4 frame rows. `tools/perf/paros_p13_decode.py` shows how to encode `tel.v3` files from it. Open it read only.
- Disk is short: 2 GB for four workers. Stay under 300 MB and delete `$C/out` and `$C/target` when you finish.
- Nothing outside `/data/home/nemea/paros`. The sandbox is shared: never stop a process you did not start. No secrets,
  no `ssh`, no paid service, no upload.
- Never commit, push, stash or switch branches. Leave files uncommitted. No `pkill`, no `pgrep -f`. No other agents.
- No mention of AI tools in code, comments or reports. Plain, short English.

## Report

`design/blood-lang/<part>.md`, at most 120 lines: verdict first, the table of arms (ms, share of the best Rust arm,
rounds won, A/A), what was checked for equal bits and with how many inputs, the bad-input results, compiler bugs or
missing features you met (with the smallest example), build time and library size, lines of code, and what is not
verified. Your last message repeats the verdict and the table.

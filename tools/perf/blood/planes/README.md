# planes: the byte work of the `tel.v3` decoder and zstd, Blood against Rust

Report: `design/blood-lang/planes.md`. Everything runs on the sandbox (`design/blood-lang/BRIEF.md`).

| File | What it does |
| --- | --- |
| `prep.py` | encodes the 119 `tel.v3` files of the 2025 Bahrain race from the warm cache (8 s) |
| `race.py` | walks each file's header as `native/src/telfile.rs` does, writes one plan row per step, and the expected output from the numpy decoder |
| `planes.blood`, `package.blood` | the Blood port, and `std.compress.zstd` behind one export |
| `rust/` | the Rust arm: `build.rs` copies the shipped `telfile.rs`, `lib.rs` calls its private functions; three zstd crates |
| `build.sh`, `all.sh` | build one arm, build all arms (the first Rust build takes a minute) |
| `flags.sh` | builds with other `blood build` flags and prints time, size and hash of each library |
| `bench.py` | `check`, `rows`, `kernels`, `zstd`, `bad` |

```bash
export TIF1_BOX=tif1ai-tests TIF1_BOX_ROOT=/data/home/nemea/paros OPENBLAS_NUM_THREADS=1
python3 tools/perf/box_run.py --id BLplanes --check --timeout 300 -- 'cd tools/perf/blood/planes; $R/venv5/bin/python prep.py --cache $R/cache/warm --out $C/out/race; bash all.sh; OPENBLAS_NUM_THREADS=1 $R/venv5/bin/python bench.py check bad'
python3 tools/perf/box_run.py --id BLplanes --timeout 200 -- 'cd tools/perf/blood/planes; OPENBLAS_NUM_THREADS=1 $R/venv5/bin/python bench.py rows zstd kernels --rounds 10'
```

Pitfalls:

- Set `OPENBLAS_NUM_THREADS=1`. numpy starts OpenBLAS threads that spin for some milliseconds, which makes the CPU
  clocks run four times faster than the wall clock at the start of a process.
- `blood build` must run inside the package folder.
- structured-zstd needs 32 bytes of room behind the content for its fast copy: `SLACK` in `bench.py`.
- `race.py` stops when a buffer of a file has no row, so a new column encoding shows up as an error.

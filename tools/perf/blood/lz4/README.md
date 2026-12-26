# LZ4 frame decode: Blood against Rust

Question: is `native/src/lz4.rs` (Rust over the C library liblz4) faster or slower than the same
decoder written in Blood? The answer is in `design/blood-lang/lz4.md`. Nothing here ships.

| File | What it is |
| --- | --- |
| `blood/frame.blood` | the frame code of `lz4.rs`, line by line; exports `lz4b_frame_into` and `lz4b_frame_pkg` |
| `blood/block.blood` | the block decoder of the arm `blood`, with liblz4's rules for damaged blocks |
| `blood/stock.blood` | the block decoder of Blood's own `pkg/lz4` (v0.0.23, MIT), not changed: the arm `bloodpkg` |
| `rust/src/lib.rs` | the exported function; the feature `liblz4` compiles `native/src/lz4.rs` itself |
| `rust/src/frame.rs` | a copy of its frame code, for the features `flex_safe`, `flex_unsafe` (lz4_flex) and `port` |
| `rust/src/port.rs` | `block.blood` written in Rust, step for step |
| `build.sh` | builds every arm into `$C/out/lz4` |
| `bench.py` | byte checks, damaged inputs and timings; its docstring lists the modes |

Everything runs on the sandbox, from the root of the repository:

```bash
export TIF1_BOX=tif1ai-tests TIF1_BOX_ROOT=/data/home/nemea/paros
python3 tools/perf/box_run.py --id BLlz4 --check --timeout 500 -- 'bash tools/perf/blood/lz4/build.sh rust blood'
python3 tools/perf/box_run.py --id BLlz4 --check --timeout 300 -- \
    '$R/venv5/bin/python tools/perf/blood/lz4/bench.py check fuzz --cache $R/cache/warm --libs $C/out/lz4'
python3 tools/perf/box_run.py --id BLlz4 --timeout 200 -- \
    '$R/venv5/bin/python tools/perf/blood/lz4/bench.py time --cache $R/cache/warm --libs $C/out/lz4'
```

Pitfalls:

- Build Rust before Blood: `$R/blood/env.sh` changes `HOME`, where cargo keeps its registry.
- `RUSTFLAGS` does not reach `lz4.c`, which holds the hot loop of the liblz4 arms. `build.sh` sets `CFLAGS` too.
- A trap in Blood returns 0. `bench.py` reads `blood_last_trap_code()` in the checks, not in the timings.

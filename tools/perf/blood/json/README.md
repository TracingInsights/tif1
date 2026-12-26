# Lap JSON decoder in Blood and in Rust

The JSON parser of `native/src/lib.rs` without pyo3, as two shared libraries with one C signature.
Python calls them with `ctypes`. The report is `design/blood-lang/json.md`.

| File | What it is |
| --- | --- |
| `rust/src/shipped.rs` | the shipped parser, a copy without a change (`check.py` compares it with the source) |
| `rust/src/lib.rs` | the C signature, the output rows, and the shipped parser's result written into them |
| `rust/src/flat.rs` | the same grammar, written straight into the caller's buffers |
| `rust/src/simd.rs`, `pow5.rs` | `parse`: float parser with the method of Blood's standard library; `direct`: a plain number in one pass, without looking for its end first |
| `lapjson.blood` | `flat.rs` in Blood |
| `float.blood`, `pow5.blood` | `simd.rs` in Blood; `build.sh` sets `DIRECT` (one pass) and `OWN` (else `std.num.parse_f64_bytes`) |
| `pull.blood` | the same output through `std.json.Pull` |
| `build.sh` | builds every arm into `$C/out/json` |
| `arms.py`, `laps.py` | loads the arms, reads their output, reads the laps from the cache |
| `check.py` | equal bits and equal refusals: `real`, `cases`, `numbers`, `fuzz`, `limits` |
| `bench.py` | interleaved timing |
| `mix.py` | what the payloads hold |

Run it on the sandbox, from the root of the tree (`TIF1_BOX` and `TIF1_BOX_ROOT` as in
`design/blood-lang/BRIEF.md`):

```bash
python3 tools/perf/box_run.py --id BLjson --check --timeout 300 -- 'bash tools/perf/blood/json/build.sh rust blood'
python3 tools/perf/box_run.py --id BLjson --check --timeout 100 -- \
  '$R/venv5/bin/python tools/perf/blood/json/check.py real $R/cache/warm rust-flat blood blood-v3'
python3 tools/perf/box_run.py --id BLjson --timeout 150 -- \
  '$R/venv5/bin/python tools/perf/blood/json/bench.py $R/cache/warm rust rust-simd blood rust-simd#2'
```

Arms: `rust` (shipped parser), `rust-flat`, `rust-simd`, `rust-direct`; `blood` (standard library floats),
`blood-own` (the pair of `rust-simd`), `blood-direct` (the pair of `rust-direct`), `blood-pull`; each also as `-v3`.

Pitfalls:

- Build Rust before `env.sh` is sourced: it changes `HOME`. `build.sh` uses a subshell for each.
- An arm that runs twice in a row on one lap is 4 to 5% faster the second time. `bench.py` keeps twins apart.
- A trap in Blood returns 0. A panic in a Rust arm ends the Python process.
- `pull` differs from the other arms in `cases`, `numbers` and `fuzz`: it is stricter. See the report.
- `blood build --lto thin` and `--opt 3` gave the same library, byte for byte, as `--release` alone.

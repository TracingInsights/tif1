# The `tel.v3` prediction kernels in Blood and in Rust

A trial of 26 December 2026: is Blood faster than Rust for `native/src/telcols.rs`? It is not. Result and numbers:
`design/blood-lang/kernels.md`. Nothing here ships.

- `kernels.blood`, `package.blood`: the port. `k_*` follows the Rust source, `t_*` are tuned versions.
- `rust/lib.rs`: the real `telcols.rs` behind plain C functions (`k_*`). `rust/mirror.rs`: the Blood text written back in
  Rust (`m_*`) and the tuned versions (`t_*`). `rust/pool.rs`: an allocator for the comparison only, it never gives memory back.
- `build.sh`: builds every library into `$C/out`.
- `bench.py`: `encode`, `bits`, `fuzz`, `leaks`, `time`, `passes`. Its docstring explains each one.

Run it on the sandbox only (see `design/blood-lang/BRIEF.md`), from the root of the repository:

```bash
export TIF1_BOX=tif1ai-tests TIF1_BOX_ROOT=/data/home/nemea/paros
python3 tools/perf/box_run.py --id BLkernels --check --timeout 300 -- 'bash tools/perf/blood/kernels/build.sh &&
  B="$R/venv5/bin/python tools/perf/blood/kernels/bench.py"; A="rust rust:t rust-v3 rust-v3:t blood blood:t blood-v3 blood-v3:t";
  $B encode; $B bits $A; $B fuzz $A; $B leaks blood-v3 rust-v3'
python3 tools/perf/box_run.py --id BLkernels --timeout 200 -- 'B="$R/venv5/bin/python tools/perf/blood/kernels/bench.py";
  A="rust-v3 rust-v3-again rust-v3:t rust-pool-v3:t blood-v3 blood-v3-again blood-v3:t"; $B time $A; $B passes $A --rounds 24'
```

Pitfalls:

- An export returns 1 for success. A Blood trap returns 0.
- Have an A/A arm (`-again`) for each language. An order of the arms that only turns gave the same code 5% apart.
- `time` runs an input several times in a row, which trains the branch predictor. `passes` does not, but it is noisier.
- Three minutes of waiting for the shared sandbox are normal.

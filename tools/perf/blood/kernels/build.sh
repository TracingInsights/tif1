#!/bin/bash
# Build every arm on the sandbox into $C/out:
#   python3 tools/perf/box_run.py --id BLkernels --check --timeout 300 -- 'bash tools/perf/blood/kernels/build.sh [rust] [blood] [lto]'
# rust: rust.so, rust-v3.so, rust-pool.so and rust-pool-v3.so (rust/pool.rs instead of malloc). blood: blood.so, blood-v3.so. lto: blood-v3-o3.so, blood-v3-lto.so.
here=$(cd "$(dirname "$0")" && pwd)
out=$C/out; mkdir -p "$out"
want=" ${*:-rust blood} "
ms() { echo $(($(date +%s%N) / 1000000)); }
report() { echo "$1: $2 ms, $(stat -c %s "$out/$1.so" 2>/dev/null) bytes, fma: $(objdump -d "$out/$1.so" 2>/dev/null | grep -cE 'vfn?m(add|sub)')"; }
if [[ $want == *" rust "* ]]; then
    for arm in rust rust-pool rust-v3 rust-pool-v3; do
        flags=""; [[ $arm = *-v3 ]] && flags="-C target-cpu=x86-64-v3"
        more=""; [[ $arm = *pool* ]] && more="--features pool"
        t=$(ms)
        rm -f "$out/$arm.so" "$C/target/$arm/release/libblk_kernels.so"
        (cd "$here/rust" && RUSTFLAGS="$flags" CARGO_HOME=$out/cargo CARGO_TARGET_DIR=$C/target/$arm cargo build --release -j 2 $more 2>&1 | tail -30)
        cp "$C/target/$arm/release/libblk_kernels.so" "$out/$arm.so" || exit 1
        report $arm $(($(ms) - t))
    done
fi
. "$R/blood/env.sh"
cd "$here" || exit 1
blood_arm() { # name, cpu, further flags
    local arm=$1 cpu=$2 t; shift 2; t=$(ms)
    rm -f "$out/$arm.so" # a refused build must not leave the old library
    BLOOD_CPU=$cpu blood --db "$out/bdb" build kernels --release "$@" --emit cdylib --emit-header "$out/kernels.h" -o "$out/$arm.so" 2>&1 | head -60
    [ -f "$out/$arm.so" ] || { echo "$arm: BUILD FAILED"; exit 1; }
    report "$arm" $(($(ms) - t))
}
[[ $want == *" blood "* ]] && { blood_arm blood generic; blood_arm blood-v3 x86-64-v3; }
[[ $want == *" lto "* ]] && { blood_arm blood-v3-o3 x86-64-v3 --opt 3; blood_arm blood-v3-lto x86-64-v3 --lto thin; }
true

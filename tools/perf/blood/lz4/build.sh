#!/bin/bash
# Build every arm of the lz4 comparison into $C/out/lz4 (sandbox only, through box_run.py):
#   python3 tools/perf/box_run.py --id BLlz4 --check --timeout 500 -- 'bash tools/perf/blood/lz4/build.sh rust blood'
# Arguments: rust, blood (either or both). Prints build time, library size and the count of vfmadd.
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=$C/out/lz4
mkdir -p "$out"
report() { # name start_ns
    echo "$1: $((($(date +%s%N) - $2) / 1000000)) ms, $(stat -c %s "$out/$1.so") bytes, vfmadd $(objdump -d "$out/$1.so" | grep -c vfmadd), ymm $(objdump -d "$out/$1.so" | grep -c ymm)"
}
rust_arm() { # name feature cpu
    local start; start=$(date +%s%N)
    local flags="" cflags=""
    [[ "$3" = *v3 ]] && flags="-C target-cpu=x86-64-v3" && cflags="-march=x86-64-v3"
    # `lz4.c` holds the hot code of the liblz4 arm: it needs the CPU level in CFLAGS.
    (cd "$here/rust" && CARGO_HOME=$C/out/cargo CARGO_TARGET_DIR=$C/target/$3 RUSTFLAGS=$flags CFLAGS=$cflags \
        cargo build --release -q -j 2 --features "$2" 2>&1 | grep -A8 "^error" | head -40)
    cp "$C/target/$3/release/liblz4r.so" "$out/$1.so" && report "$1" "$start"
}
blood_arm() { # name cpu flags...
    local start name=$1 cpu=$2; start=$(date +%s%N); shift 2
    rm -f "$out/$name.so"
    (cd "$here/blood" && BLOOD_CPU=$cpu blood build lz4b --release --emit cdylib "$@" -o "$out/$name.so" 2>&1 | head -60)
    [ -f "$out/$name.so" ] && report "$name" "$start"
}
for part in "$@"; do
    case $part in
    rust)
        rust_arm rust liblz4 base
        rust_arm rust-v3 liblz4 v3
        for f in flex_safe flex_unsafe port; do
            rust_arm "$f" $f base
            rust_arm "$f-v3" $f v3
        done
        cp "$out/rust.so" "$out/rust-again.so"
        # `lz4.c` built by the Clang that Blood uses, not by the system's GCC.
        export CC=$R/blood/bin/clang
        rust_arm rust-clang liblz4 clang
        rust_arm rust-clang-v3 liblz4 clang-v3
        unset CC
        ;;
    blood)
        . "$R/blood/env.sh"
        blood_arm blood generic
        blood_arm blood-v3 x86-64-v3
        ;;
    esac
done

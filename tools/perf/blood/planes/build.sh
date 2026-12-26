#!/bin/bash
# Build the arms on the sandbox into $C/out: libblood-<cpu><suffix>.so and librust-<cpu>.so.
#   build.sh blood [CPU SUFFIX FLAGS...]     build.sh rust [CPU]
cd "$(dirname "$0")" || exit 1
started=$(date +%s%N)
if [ "$1" = blood ]; then
    . "$R/blood/env.sh"
    cpu=$2; so=$C/out/libblood-$cpu$3.so; shift 3
    BLOOD_CPU=$cpu blood build planes --release --emit cdylib -o "$so" "$@" 2>&1 | head -60
else
    cpu=$2; so=$C/out/librust-$cpu.so
    [ "$cpu" = generic ] || export RUSTFLAGS="-C target-cpu=$cpu"
    CARGO_HOME=$C/out/cargo CARGO_TARGET_DIR=$C/target/$cpu cargo build --release -q -j 2 --manifest-path rust/Cargo.toml 2>&1 | grep -v "^warning" | head -60
    cp "$C/target/$cpu/release/libplanes_rust.so" "$so"
fi
[ -f "$so" ] && echo "$so $((($(date +%s%N) - started) / 1000000)) ms $(stat -c %s "$so") bytes vfmadd $(objdump -d "$so" | grep -c vfmadd)"

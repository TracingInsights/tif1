#!/bin/bash
# Build every arm into $C/out/json on the sandbox (run by box_run.py):
#   python3 tools/perf/box_run.py --id BLjson --check --timeout 300 -- 'bash tools/perf/blood/json/build.sh rust blood'
# Blood variants: `direct` (numbers in one pass), `own` (float parser of float.blood) and the standard library's, for generic and v3; `blood-all` adds v3 with `--lto thin` and `--opt 3`.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
OUT=$C/out/json
mkdir -p "$OUT"
say() { echo "$1: $((($(date +%s%N) - $2) / 1000000)) ms, $(stat -c %s "$3" 2>/dev/null) bytes"; }
rust() {
    cd "$HERE/rust" || exit 1
    for cpu in x86-64 x86-64-v3; do
        t=$(date +%s%N)
        RUSTFLAGS="-C target-cpu=$cpu" CARGO_TARGET_DIR=$C/target cargo build --release --locked 2>&1 | grep -E "^(error|warning)|-->" -A6 | head -60
        cp "$C/target/release/liblapjson.so" "$OUT/rust-$cpu.so" && say "rust $cpu" "$t" "$OUT/rust-$cpu.so"
    done
}
blood_one() { # name, cpu, flags
    name=$1; cpu=$2; shift 2
    t=$(date +%s%N)
    BLOOD_CPU=$cpu blood build lapjson --release "$@" --emit cdylib -o "$OUT/$name.so" 2>&1 | head -60
    say "$name" "$t" "$OUT/$name.so"
}
blood_all() {
    . "$R/blood/env.sh"
    rm -rf "$C/out/pkg"; mkdir -p "$C/out/pkg"; cp "$HERE"/*.blood "$C/out/pkg"
    cd "$C/out/pkg" || exit 1
    blood_one blood-direct-generic generic
    blood_one blood-direct-v3 x86-64-v3
    sed -i 's/DIRECT: bool = true/DIRECT: bool = false/' float.blood
    blood_one blood-own-generic generic
    blood_one blood-own-v3 x86-64-v3
    sed -i 's/OWN: bool = true/OWN: bool = false/' float.blood
    blood_one blood-generic generic
    blood_one blood-v3 x86-64-v3
    if [ "${1:-}" = all ]; then
        blood_one blood-v3-lto x86-64-v3 --lto thin
        blood_one blood-v3-o3 x86-64-v3 --opt 3
    fi
    for so in "$OUT"/*.so; do echo "$(basename "$so") vfmadd: $(objdump -d "$so" | grep -c vfmadd)"; done
}
for part in "$@"; do
    case $part in rust) (rust) ;; blood) (blood_all) ;; blood-all) (blood_all all) ;; esac
done

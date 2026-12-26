#!/bin/bash
# Do `--opt` and `--lto` change the library? A second build with equal settings takes ~0.2 s: the compiler reuses the first.
cd "$(dirname "$0")" || exit 1
. "$R/blood/env.sh"
export BLOOD_OBJ_CACHE=0 BLOOD_CPU=x86-64-v3
mkdir -p "$C/out/flags"
i=0
for flags in "" "--opt 3" "--lto thin" "--opt 3 --lto thin" "--opt 0" "--opt 2" "--lto off"; do
    rm -rf .blood
    started=$(date +%s%N)
    # shellcheck disable=SC2086
    blood build planes --release --emit cdylib -o "$C/out/flags/$i.so" $flags 2>&1 | grep -v "^ok"
    echo "release $flags: $((($(date +%s%N) - started) / 1000000)) ms $(stat -c %s "$C/out/flags/$i.so") bytes $(sha256sum < "$C/out/flags/$i.so" | cut -c1-12)"
    i=$((i + 1))
done

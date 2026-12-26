#!/bin/bash
# Build `hello` with Blood on the sandbox and call it from Python (after setup_box.sh):
#   python3 tools/perf/box_run.py --id BLOOD --check --timeout 200 -- 'bash tools/perf/blood/gate.sh'
. "$R/blood/env.sh"
cd "$(dirname "$0")/hello" || exit 1
for cpu in generic x86-64-v3; do
    so=$TMPDIR/libhello-$cpu.so
    echo "== $cpu"
    start=$(date +%s%N)
    BLOOD_CPU=$cpu blood build hello --release --emit cdylib --emit-header "$TMPDIR/hello.h" -o "$so" 2>&1 | head -40
    echo "build $((($(date +%s%N) - start) / 1000000)) ms, $(stat -c %s "$so" 2>/dev/null) bytes"
    [ -f "$so" ] && "$R/venv5/bin/python" ../gate.py "$so"
    echo "vfmadd in the library: $(objdump -d "$so" 2>/dev/null | grep -c vfmadd)"
done
grep -vE '^\s*$' "$TMPDIR/hello.h" | head -60
rm -rf .blood

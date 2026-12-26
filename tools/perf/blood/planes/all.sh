#!/bin/bash
# Build the four libraries side by side (two processes) on the sandbox: `bash all.sh`, output in $C/out.
# `--opt 3` and `--lto thin` give the same bytes as `--release` alone, so they have no arm of their own.
cd "$(dirname "$0")" || exit 1
rm -f "$C"/out/lib*.so
(bash build.sh rust generic; bash build.sh blood generic "") > "$C/out/generic.log" 2>&1 &
bash build.sh rust x86-64-v3
bash build.sh blood x86-64-v3 ""
wait
cat "$C/out/generic.log"

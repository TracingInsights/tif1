#!/bin/bash
# Paros: 10 or 20 laps per columnar file? Cold A/B, each arm on the files of its own tree.
#   PY=<python with tif1-native 0.4.0> bash tools/perf/paros_laps_per_file.sh <primed cache> <reps> <out folder>
# Control: the tree as it is (10). Candidate: a copy of src with COLUMNAR_CHUNK_LAPS = 20.
set -e
cache=$1 reps=$2 out=$3
py=${PY:-python}
mkdir -p "$out"; rm -rf "$out/src20"; cp -r src "$out/src20"
sed -i 's/^COLUMNAR_CHUNK_LAPS = 10$/COLUMNAR_CHUNK_LAPS = 20/' "$out/src20/tif1/core_utils/constants.py"
grep -q '^COLUMNAR_CHUNK_LAPS = 20$' "$out/src20/tif1/core_utils/constants.py"
for link in "100 50" "8 6"; do
  set -- $link
  for lib in pandas polars; do
    echo "=== $lib, link $1 MB/s"
    $py tools/perf/paros_p11_cold.py --cache "$cache" --control-src src --control-files-pkl "$out/f10.pkl" \
      --candidate-src "$out/src20" --files-pkl "$out/f20.pkl" --lib $lib --reps "$reps" --connect-ms 35 \
      --link-mbps "$1" --conn-mbps "$2" --workloads driver_tel,notebook4,all_tel
  done
done

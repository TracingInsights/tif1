#!/bin/bash
# Paros: the whole round against another tree, cold, with today's files and with the new ones.
#   PY=<python with the tree's tif1-native> bash tools/perf/paros_final_cold.sh <control src> <primed cache> <reps> <out folder>
# Local TLS CDN with a limited link (paros_p7_cold_local.py); the new files are encoded by this tree.
# Pitfall: both arms use the same Python environment, so the control must not read the new files.
set -e
control=$1 cache=$2 reps=$3 out=$4
py=${PY:-python}
mkdir -p "$out"
run() {
  $py tools/perf/paros_p7_cold_local.py --control-src "$control" --candidate-src src --cache "$cache" \
    --files-cache "$out/files.pkl" --connect-ms 35 --candidate-env P7_SEASON=complete \
    --workloads load,driver_tel,all_tel "$@"
}
for lib in pandas polars; do
  echo "=== verify, $lib"
  run --verify --lib $lib --scenario published
done
for link in "100 50" "8 6"; do
  set -- $link
  for scenario in published today; do
    for lib in pandas polars; do
      echo "=== $scenario, $lib, link $1 MB/s"
      season=P7_SEASON=complete; [ $scenario = today ] && season=
      run --lib $lib --scenario $scenario --reps "$reps" --link-mbps "$1" --conn-mbps "$2" --candidate-env "$season"
    done
  done
done

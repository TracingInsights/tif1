#!/bin/bash
# Mycenae: the checks of the combined tree, one heavy job at a time.
# Usage: mycenae_combined.sh ROOT PART...   PART: tests parity sessions charts ab
#   ROOT holds control/ (9cf7edb), integ/ (this tree), cache/master.sqlite (primed),
#   venv-new/ (uv sync --all-extras --frozen of this tree, with the project itself); OLDPY is an interpreter with the old lock.
# Results: ROOT/final/<job>.log and .json, one line per job in ROOT/final/status.
# Every arm reads its own copy of the primed cache, so no arm sees the other's rows.
R=$(realpath "$1"); shift
NEW=$R/venv-new/bin/python; OLD=${OLDPY:-$NEW}; O=$R/final; C=$R/control/src; I=$R/integ/src
mkdir -p "$O"; cd "$R/integ" || exit 1
# Compiled first: with PYTHONDONTWRITEBYTECODE an edited module is compiled again in every
# timed process (models_polars.py: ~38 ms), which looks like a regression of the edited tree.
"$NEW" -m compileall -q "$C" "$I"
# uv does not compile what it installs: a fresh environment pays the same way.
"$NEW" -m compileall -q -j 4 "$("$NEW" -c 'import sysconfig; print(sysconfig.get_path("purelib"))')" > /dev/null 2>&1
export HOME=$R/home PYTHONDONTWRITEBYTECODE=1 MPLBACKEND=Agg; unset TIF1_CACHE_DIR TIF1_OFFLINE_MODE
job() { # name command...
  local n=$1; shift
  "$OLD" tools/perf/heavy.py --exclusive-name "final-$n" -- "$@" > "$O/$n.log" 2>&1
  echo "$n $?" >> "$O/status"
}
copy() { [ -f "$R/cache/$1/cache.sqlite" ] || { mkdir -p "$R/cache/$1"; cp --reflink=auto "$R/cache/master.sqlite" "$R/cache/$1/cache.sqlite"; }; }
tree() { env PYTHONPATH="$2" TIF1_CACHE_DIR="$R/cache/$1" TIF1_OFFLINE_MODE=true "${@:3}"; }
export -f tree; export R

tests() {
  export PYTHONPATH=$I
  local t="$NEW -m pytest -q --no-cov -p no:cacheprovider -n 4"
  ls tests/unit/test_*.py | awk -v o="$O" '{print > (o "/files" NR % 6)}'
  for i in 0 1 2 3 4 5; do job unit$i $t $(cat "$O/files$i") & done
  job property $t tests/property &
  job perf_gate "$NEW" -m pytest tests/perf_gate -m perf_gate -p no:xdist -o addopts='' -q -s -p no:cacheprovider &
  wait; unset PYTHONPATH
}
pair() { # name lib-or-dash tool: digest both trees and compare
  local n=$1 lib=$2 tool=$3 arg=; [ "$lib" = - ] || arg="--lib $lib"
  job "$n" bash -c "tree fin_ctl $C $OLD $tool $arg --out $O/$n.ctl.json && tree fin_cand $I $OLD $tool $arg --out $O/$n.cand.json && $OLD $tool --compare $O/$n.ctl.json $O/$n.cand.json"
}
parity() {
  copy fin_ctl; copy fin_cand
  for lib in pandas polars; do
    pair delphi_$lib $lib tools/perf/delphi_parity.py &
    pair m9_$lib $lib tools/perf/mycenae_m9_compare.py &
    pair m15_$lib $lib tools/perf/mycenae_m15_parity.py &
    pair m18_$lib $lib tools/perf/mycenae_m18_parity.py &
  done
  pair m5 - tools/perf/mycenae_m5_ergast_parity.py &
  pair m6 - tools/perf/mycenae_m6_ergast_parity.py &
  job m10 bash -c "tree fin_ctl $C $OLD tools/perf/mycenae_m10_parity.py > $O/m10.a; tree fin_cand $I $OLD tools/perf/mycenae_m10_parity.py > $O/m10.b; diff $O/m10.a $O/m10.b && wc -l $O/m10.b" &
  wait
}
sessions() { # the session surfaces only: after a late edit of core.py
  copy fin_ctl; copy fin_cand
  for lib in pandas polars; do
    pair delphi_$lib $lib tools/perf/delphi_parity.py &
    pair m15_$lib $lib tools/perf/mycenae_m15_parity.py &
    pair m18_$lib $lib tools/perf/mycenae_m18_parity.py &
  done
  wait
}
charts() {
  copy fin_ctl; copy fin_cand; copy fin_ab
  job figs_m2 bash -c "tree fin_ctl $C $OLD tools/perf/mycenae_m2_charts.py digest > $O/m2.a; tree fin_cand $I $OLD tools/perf/mycenae_m2_charts.py digest > $O/m2.b; diff $O/m2.a $O/m2.b && wc -l $O/m2.b" &
  job figs_m3 bash -c "tree fin_ctl $C $OLD tools/perf/mycenae_m3_charts.py digest $O/m3.a.json; tree fin_cand $I $OLD tools/perf/mycenae_m3_charts.py digest $O/m3.b.json; $OLD tools/perf/mycenae_m3_charts.py compare $O/m3.a.json $O/m3.b.json" &
  job figs_m4 bash -c "tree fin_ab '' $OLD tools/perf/mycenae_m4_charts.py parity $C $I" &
  job figs_m1 bash -c "tree fin_ab '' $OLD tools/perf/mycenae_m1_ab.py parity --control-src $C --candidate-src $I --cases 0,1" &
  wait
}
ab() { # one cache for both arms: only the code differs
  copy fin_ab
  for lib in pandas polars; do
    for f in lap_methods tel_methods session_props ergast multi charts circuit driver_api; do
      [ $lib.$f = polars.charts ] && continue
      job ab_${lib}_$f bash -c "tree fin_ab '' $OLD tools/perf/mycenae_ab.py --control-src $C --candidate-src $I --lib $lib --flows $f --pairs 8 --out $O/ab_${lib}_$f.json" &
    done
  done
  wait
}
for p in "$@"; do "$p"; done
sort "$O/status"

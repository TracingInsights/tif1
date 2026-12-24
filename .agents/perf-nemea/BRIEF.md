# Nemea performance round: brief for the workers

tif1 is a Python library for Formula 1 timing and telemetry data, a faster
drop-in for fastf1. Speed is its reason to exist. In this round each worker
takes one hypothesis from `HYPOTHESES.md` (same folder), measures it, and
ships it or rejects it with numbers. Read the repository's `AGENTS.md` first:
it is authoritative on architecture, style and constraints. Then read your
section of `HYPOTHESES.md` and grep `DO_NOT_RETRY.md` for your topic.

## Where things are

`R=~/.cache/tif1-perf/nemea`

- `$R/<ID>`: your tree (e.g. `$R/NM3`), a clone. Edit only here.
- `$R/control`: the frozen control, main at 702b260. Read only.
- `$R/control_nohuge`: the control with one line changed: tif1's huge-page buffers are off. **NM3, NM4
  and NM9 use this as their control.** Their trees have the same line, so that the stalls NM1 fixes do
  not hide their own effect. Do not report that line as your change.
- `$R/cache/warm`: the shared cache, both backends: 2025 Bahrain race and qualifying with telemetry;
  without telemetry FP2, the China sprint, races 1-8 of 2025, Monaco 1998 and Monza 2010; the Ergast
  queries of the survey. Use it for both arms, offline (`TIF1_OFFLINE_MODE=true`), only under the lock
  below. If your change alters what the cache stores, make your own copy in `$R/cache/<ID>` (about
  300 MB) and delete it when you finish.
- `$R/venv/bin/python`: the interpreter (3.13, pandas 3.1.2, polars 2.2.0, numpy 2.5.5, pyarrow
  26.0.1, tif1-native 0.2.1). Shared by all workers: never install into it.
- The owner's checkout is read only for you.
- Old round reports: `git show HEAD:.agents/perf-<round>/<file>` in your tree.
  Paths under `/tmp/...` and `~/Documents/tif1` in them are gone.

## Where to measure: the sandbox (owner's decision, 24 December 2026)

Final A/B runs, parity and test files run on the instabox sandbox, not on the laptop. It is quiet, has 4
cores and 8 GB, the same package versions, the controls and the cache:

```bash
$PY tools/perf/box_run.py --id $ID --get .agents/perf-nemea/${ID}_flows_pandas.json -- '$PY tools/perf/mycenae_ab.py --survey tools/perf/nemea_survey.py --control-src $R/control/src --candidate-src $C/src --lib pandas --pairs 8 --flows driver_loop --out .agents/perf-nemea/${ID}_flows_pandas.json'
$PY tools/perf/box_run.py --id $ID -- '$PY tools/perf/delphi_parity.py --lib pandas --out $R/${ID}_pp.json && $PY tools/perf/delphi_parity.py --compare $R/parity_pandas.json $R/${ID}_pp.json; rm -f $R/${ID}_pp.json'
$PY tools/perf/box_run.py --id $ID -- 'env -u TIF1_CACHE_DIR -u TIF1_OFFLINE_MODE $PY -m pytest tests/unit/test_x.py -q --no-cov -p no:cacheprovider -n 3'
```

Single quotes matter: `$PY`, `$R`, `$C` (your tree there) and `$ID` are set on the sandbox. Read the docstring of
`box_run.py`. It sends your tree when it changed and takes the sandbox's one lock. Keep a command under 3
minutes, ignore the load average and never touch anything outside
`/data/home/nemea`. No secrets, no other machine, no `ssh`. If the sandbox is paused or cooling down (exit
98 or 75), wait and try again; use `heavy.py` on the laptop only when it stays away for 15 minutes. Say in
the report where each number comes from: 4 cores there, 32 threads on the laptop. Memory there is healthy,
so a claim about fragmented memory needs the laptop.

## Everything runs on the sandbox (owner, 24 December 2026, 09:46 IST; replaces every other note on this)

**No measurement, test, parity run, sweep, lint, type check or build on the laptop**, not even a small probe.
`heavy.py` in your tree is blocked, and jobs that waited on the laptop were stopped. Any text below or in
`REVIEW.md` that allows laptop runs is void. On the laptop: read, edit, grep and git only.

- Timing: `box_run.py --id $ID -- '...'`. It gets the sandbox to itself.
- Check (tests, parity, sweeps, lint, types, builds): add `--check`. Two run side by side; at most two processes
  each (`-n 2`, `cargo -j 2`). Join small checks into one call.
- `native/` is sent too; cargo builds go to `$C/target`. Python 3.15: `uv python install 3.15` and a venv under
  `/data/home/nemea/<ID>/out`, nothing outside.
- Send only what you still need. An A/A arm only for a claim under 10%. Do not repeat a timing that won 8 of 8.
- Laptop numbers you already have may stay, marked "laptop". No new ones. Fragmented memory (NM1) keeps its
  existing numbers.
- The sandbox is ours alone for this round (owner, 09:55 IST). **Do not wait for a low load average** in your
  commands: it lags by a minute, and `box_run.py` already checks that nothing else runs before a timing. A
  timing is valid when the A/B is interleaved. Do not repeat one because of the load printed before it.
- If the sandbox is away (exit 98 or 75), wait and retry. There is no fallback to the laptop.

## Laptop rules (hard limits)

- The laptop is shared, runs hot and is short of memory. Every benchmark, test,
  lint, type check and build goes through the wrapper, which runs one job at a
  time for all workers and pauses it before the CPU reaches 90 C:
  `$PY tools/perf/heavy.py --exclusive-name <ID> -- <command>`
- Never run a heavy command without it, never two at once, at most `-n 2`
  pytest workers. You may wait in its queue for minutes. Do not raise the temperature limits.
- Others wait for the lock: keep one job under about a minute. Split longer
  ones into independent parts, one wrapper call each. Do not cut pairs below 8
  for a final A/B, and do not skip checks to save time.
- Reading files, grep and git are free. So is a small probe: one process, one thread, under 10 seconds,
  not used as a final number. Final A/B runs, tests, builds, parity and anything parallel take the lock.
  Join probes and tests into few lock calls: the queue is the bottleneck of the round.
- A run with `PAUSED n` (n > 0) in the wrapper's last line is not a valid
  timing: repeat it.
- No GPU, no ssh, no paid services, no secrets, no power-profile changes, no
  `pkill`/`pgrep -f`. Stop only processes you started, by PID.
- No git worktrees, no second virtualenv (NM11 may make one). Delete your scratch files at the end.

## Git rules

Never commit, push, stash, tag, switch branches or open a PR. Leave your
changes uncommitted in your tree. The integrator collects them.

## Commands (from `$R/<ID>`)

```bash
R=~/.cache/tif1-perf/nemea; ID=<ID>; cd $R/$ID
PY=$R/venv/bin/python; BIN=$(dirname $PY)
export PYTHONPATH=$R/$ID/src HOME=$R/home TIF1_CACHE_DIR=$R/cache/warm TIF1_OFFLINE_MODE=true
H="$PY tools/perf/heavy.py --exclusive-name $ID --"

# survey flows (first and second call per step); PYTHONPATH picks the tree
$H $PY tools/perf/nemea_survey.py --flows driver_loop --lib polars   # also mycenae_survey.py
# interleaved warm A/B against the control
$H $PY tools/perf/delphi_warm_ab.py --control-src $R/control/src --control-cache $R/cache/warm \
   --candidate-src $R/$ID/src --candidate-cache $R/cache/warm --lib polars --pairs 8 \
   --workloads laps --out .agents/perf-nemea/${ID}_ab_polars.json
# the same A/B over survey flows
$H $PY tools/perf/mycenae_ab.py --survey tools/perf/nemea_survey.py --control-src $R/control/src --candidate-src $R/$ID/src \
   --lib polars --pairs 8 --flows tel_methods --out .agents/perf-nemea/${ID}_flows_polars.json
# parity: 133 pandas and 131 polars surfaces; 0 may differ
$H $PY tools/perf/delphi_parity.py --lib polars --out $R/${ID}_parity_polars.json
$PY tools/perf/delphi_parity.py --compare $R/parity_polars.json $R/${ID}_parity_polars.json
# tests: the files that cover what you changed, plus your new ones
env -u TIF1_CACHE_DIR -u TIF1_OFFLINE_MODE $H $PY -m pytest tests/unit/test_x.py -q --no-cov -p no:cacheprovider -n 2
$H $BIN/ruff check src tests tools; $H $BIN/ruff format src tests tools
$H $BIN/ty check --python $(dirname $BIN) src/tif1
```

The integrator runs the whole unit suite, the property suite and the perf gate
on the combined tree. Tell them which tests you did not run.

## Rules for the change

1. Same answers: values, dtypes, column order, index, class and exceptions stay
   identical, unless your section allows a difference. The parity digest does
   not cover every method: when you change one it does not cover, compare the
   control and your tree over real cached laps (race and qualifying) and edge
   cases (empty frame, NaT, gaps, one row), and turn that into a unit test.
2. Measure the ceiling first: if removing the whole cost would save less than
   3% of the wall or 5 ms of a first call, reject and stop there.
3. A win is at least 6 of 8 interleaved pairs and either 3% of the
   fresh-process wall or a clear phase win with the wall no worse. A rejected
   hypothesis with numbers is a good result. Never tune the benchmark.
4. A polars session never imports pandas, and must not gain numpy or pyarrow
   imports. No polars query plans on hot paths. orjson, not json. No new
   runtime dependency. A new private upstream API needs an entry and a test in
   `tests/unit/test_private_seams.py`.
5. Keep the diff small and inside your section's scope: 12 changes get merged
   by hand. Do not reformat or refactor nearby code. Do not edit
   `CHANGELOG.md`, `AGENTS.md`, `docs/`, `pyproject.toml`, `uv.lock` or the
   perf-gate baseline: put suggested text in your report.
6. Unit tests for the new path go in `tests/unit/test_nemea_<id>.py`
   (offline). Do not weaken existing tests.
7. For a claimed win below 10%, add an A/A arm (the control against a copy of itself). Identical code
   gave 632 and 886 ms for one step here, and other work on the laptop runs outside the lock. Memory is
   fragmented: when a step varies a lot, read the `compact_stall` change in `/proc/vmstat`.
8. If `.agents/perf-nemea/REVIEW.md` appears in your tree, it comes from the integrator. It is part of
   your task: read it and answer each point (fixed, or why not) in your report. `heavy.py` tells you
   when it is there. Look for it once more before you finish.
9. Time box: 90 minutes including waits. If time runs out, leave the tree
   working and report what is unfinished.

## Report: `.agents/perf-nemea/<ID>.md`

Plain, simple English, short factual sentences. Sections: Hypothesis; What
changed; Measurements (table: step, control median, candidate median, pairs
won, plus the parity count and the tests run); Verdict (SHIP, PARTIAL or
REJECT and why); Changelog text; Notes for the integrator (risks, overlap with
other files, checks not run). End your run with the verdict and the key
numbers in at most 10 lines.

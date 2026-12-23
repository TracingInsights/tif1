# Mycenae performance round: brief for the workers

tif1 is a Python library for Formula 1 timing and telemetry data, a faster
drop-in for fastf1. Speed is its reason to exist. In this round each worker
takes one hypothesis from `HYPOTHESES.md` (same folder), measures it, and
ships it or rejects it with numbers. Read the repository's `AGENTS.md` first:
it is authoritative on architecture, style and constraints. Then read your
section of `HYPOTHESES.md` and grep `DO_NOT_RETRY.md` for your topic.

## Where things are

`R=~/.cache/tif1-perf/mycenae`

- `$R/<ID>`: your tree (e.g. `$R/M3`), a sparse clone. Edit only here.
- `$R/control`: the frozen control, the tip of PR #127 (9cf7edb). Read only.
- `$R/cache/warm`: the shared primed cache (2025 Bahrain race and qualifying
  with telemetry, FP2 and the China sprint without, both backends). Use it for
  both arms, offline (`TIF1_OFFLINE_MODE=true`), only under the lock below. If
  your change alters what the cache stores, make your own copy in
  `$R/cache/<ID>` (304 MB) and delete it when you finish.
- `<checkout>`: the main checkout. Read only. Its
  `.venv/bin/python` (3.13, pandas 3.1.0, polars 2.1.0, numpy 2.5.4, pyarrow
  26.0.1, tif1-native 0.2.1) is the interpreter. Never `uv sync`, `uv run`,
  `uv pip install` or `pip install` with it.
- Old round reports: `git show HEAD:.agents/perf-<round>/<file>` in your tree.
  Paths under `/tmp/...` and `~/Documents/tif1` in them are gone.

## Laptop rules (hard limits)

- The laptop is shared, runs hot and is short of memory. Every benchmark, test,
  lint, type check and build goes through the wrapper, which runs one job at a
  time for all workers and pauses it before the CPU reaches 90 C:
  `$PY tools/perf/heavy.py --exclusive-name <ID> -- <command>`
- Never run a heavy command without it, never two at once, at most `-n 2`
  pytest workers. You may wait in its queue for minutes; use a Bash timeout of
  600000 ms. Do not raise the temperature limits.
- Others wait for the lock: keep one job under about a minute. Split longer
  ones into independent parts, one wrapper call each. Do not cut pairs below 8
  for a final A/B, and do not skip checks to save time.
- Reading files, grep and git are free.
- A run with `PAUSED n` (n > 0) in the wrapper's last line is not a valid
  timing: repeat it.
- No GPU, no ssh, no paid services, no secrets, no power-profile changes, no
  `pkill`/`pgrep -f`. Stop only processes you started, by PID.
- No git worktrees, no second virtualenv. Delete your scratch files at the end.

## Git rules

Never commit, push, stash, tag, switch branches or open a PR. Leave your
changes uncommitted in your tree. The integrator collects them. Do not start other
agents.

## Commands (from `$R/<ID>`)

```bash
R=~/.cache/tif1-perf/mycenae; ID=<ID>; cd $R/$ID
PY=<checkout>/.venv/bin/python; BIN=$(dirname $PY)
export PYTHONPATH=$R/$ID/src HOME=$R/home TIF1_CACHE_DIR=$R/cache/warm TIF1_OFFLINE_MODE=true
H="$PY tools/perf/heavy.py --exclusive-name $ID --"

# survey flows (first and second call per step); PYTHONPATH picks the tree
$H $PY tools/perf/mycenae_survey.py --flows tel_methods --lib polars
# interleaved warm A/B against the control
$H $PY tools/perf/delphi_warm_ab.py --control-src $R/control/src --control-cache $R/cache/warm \
   --candidate-src $R/$ID/src --candidate-cache $R/cache/warm --lib polars --pairs 8 \
   --workloads laps --out .agents/perf-mycenae/${ID}_ab_polars.json
# the same A/B over survey flows
$H $PY tools/perf/mycenae_ab.py --control-src $R/control/src --candidate-src $R/$ID/src \
   --lib polars --pairs 8 --flows tel_methods --out .agents/perf-mycenae/${ID}_flows_polars.json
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
5. Keep the diff small and inside your section's scope: 20 changes get merged
   by hand. Do not reformat or refactor nearby code. Do not edit
   `CHANGELOG.md`, `AGENTS.md`, `docs/`, `pyproject.toml`, `uv.lock` or the
   perf-gate baseline: put suggested text in your report.
6. Unit tests for the new path go in `tests/unit/test_mycenae_<id>.py`
   (offline). Do not weaken existing tests.
7. Time box: 90 minutes including waits. If time runs out, leave the tree
   working and report what is unfinished.

## Report: `.agents/perf-mycenae/<ID>.md`

Plain, simple English, short factual sentences. Sections: Hypothesis; What
changed; Measurements (table: step, control median, candidate median, pairs
won, plus the parity count and the tests run); Verdict (SHIP, PARTIAL or
REJECT and why); Changelog text; Notes for the integrator (risks, overlap with
other files, checks not run). End your run with the verdict and the key
numbers in at most 10 lines.

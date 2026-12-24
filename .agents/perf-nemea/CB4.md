# CB4: texts brought in line with the combined change (2026-12-24)

Scope: the snapshot of 10:44 IST (NM1, NM4-NM10, NM12, NF2, NF4, NF5 and the integrator's fixes). NM2, NM3, NM11, NF1 and
NF6 are not mentioned anywhere. No code changed: in `src/` only comments and docstrings.

## How to take it over

`CB4.patch` (this directory) holds only my edits, against the 10:44 snapshot. Use it for `src/`, because those files also
carry the combined change itself:

    R=~/.cache/tif1-perf/nemea
    git -C $R/integ apply --check $R/CB4/.agents/perf-nemea/CB4.patch
    git -C $R/integ apply $R/CB4/.agents/perf-nemea/CB4.patch

It applied to `integ` with `--check` at the time of writing. Text files only, against the base commit `702b260` (this includes the text edits that
the integrator had already made in the snapshot, so do not apply it to `integ`; use `CB4.patch` there):

    cd $R/CB4
    git diff -- AGENTS.md CHANGELOG.md COMPATIBILITY.md native/README.md docs > /tmp/cb4_texts.patch
    git diff --stat -- AGENTS.md CHANGELOG.md COMPATIBILITY.md native/README.md docs

Only my edits of the text files, without `src/`:

    git -C $R/integ apply --include='*.md' --include='*.mdx' $R/CB4/.agents/perf-nemea/CB4.patch

`docs/concepts/backends.mdx` has CRLF line ends and `docs/api-reference/models.mdx` has both kinds. I kept them.

## Files changed

| File | Why |
| --- | --- |
| `AGENTS.md` | system memory pool instead of huge pages, polars IPC readers, lone laps on both backends, cold lookahead, `PolarsEvent`, `to_pandas` threads, `tif1.utils`, pickling, plotting on polars, `import_promoted`, `_run_rows` and why it copies, `models_shared` on first use |
| `CHANGELOG.md` | Gortyn huge-page entry corrected in place, `tif1-native` line in Changed, new Nemea sections "Performance", "Fixed", and three items in "Changed" |
| `COMPATIBILITY.md` | event on polars, plotting on polars, pickling and its limits, cold loop lookahead, `lazy_telemetry_lookahead=0`, new "Warm cache" text for each backend |
| `docs/concepts/sessions.mdx` | lookahead, warm lone laps with their cost, more `session.event` differences, new section "Pickling and Other Processes" |
| `docs/migration-from-fastf1.mdx` | loop lookahead, warm cache |
| `docs/concepts/caching-strategy.mdx` | which reads use the payload or the row, system allocator, the two polars IPC readers |
| `docs/concepts/backends.mdx` | event and colors without pandas, threads of `to_pandas()` |
| `docs/architecture.mdx` | `tif1.models_polars` and `tif1.event_polars` were not listed |
| `docs/api-reference/config.mdx`, `docs/reference/environment-variables.mdx` | what `lazy_telemetry_lookahead=0` turns off |
| `docs/api-reference/core.mdx`, `models.mdx` | type of `event`, `PolarsEvent` in the class table |
| `docs/api-reference/core-utils.mdx` | `polars_to_pandas` runs on one thread up to 100,000 rows |
| `docs/api-reference/utils.mdx` | import cost, `to_datetime` route, `delta_time` input |
| `docs/api-reference/plotting.mdx` | lookups work on polars sessions |
| `native/README.md` | `tif1` no longer calls `lz4_frame_decompress_into` |
| `src/tif1/cache.py`, `config.py`, `core.py`, `core_utils/json_utils.py`, `first_wave.py`, `models.py` | comments and docstrings that described the old order of row reads, a bare slice, pyarrow as the only IPC path, or one user of `prefetch` |

`README.md` and `DATA_REFERENCE.md`: I found nothing wrong on these topics.

Changelog choices: every entry is judged against v0.11.3. The `import_promoted` race and the huge-page stall were never
released, so they are not listed as fixes. There is no "combined effect" paragraph, because no combined measurement exists.

## Checks

All on the sandbox (`box_run.py --id CB4 --check`), on the final texts:

- `tools/ste_check.py docs/ --baseline`: 0 violations, baseline check ok. It covers `docs/` only.
- `ruff check` and `ruff format --check` on the six `src/` files: passed.
- The syntax trees of these six files, without docstrings, equal those of the snapshot: no code changed.
- The new pickling example in `docs/concepts/sessions.mdx` runs as written (two worker processes, both laps with telemetry).
- A probe confirmed the statements on pickling (what keeps its session, sizes), `session.event`, plotting on polars, `delta_time`
  with telemetry frames, the `tif1.utils` import, and the array edit of the `pick_*` results.

Not run: the test suites (no code changed) and the other documentation examples.

## Claims I could not verify

- I measured nothing again. The timings are the ones of the reports.
- NM5 and NM7: laptop timings only. The changelog marks them.
- NM1: the 633 / 83 ms numbers are from the laptop; the 152 -> 162 ms cost is from the sandbox.
- NM4: my copy of `NM4.md` still had `CHECKS_PLACEHOLDER` (line 102); the copy in `integ` has it filled in.
- NM10: I found no `NM10_REVIEW.md`. 4 of 5 pairs is a small sample. `NM10.md` was completed at 10:57 IST; its numbers are those I used.
- No parity or timing run of the combined tree is known to me.

## For the integrator

1. **`session.get_driver("VER").laps` still shares arrays with `session.laps`.** `models._driver_laps_frame` returns a bare
   slice, so an edit of `driver.laps["WindDirection"].to_numpy()` reaches the session table (seen on the sandbox). NM9
   corrected only the `pick_*` methods, and the changelog claims only those.
2. A pickled polars `session.laps`, results or telemetry frame loses its session without an error. It is documented. `NM12.md` has
   the open decision.
3. A pickled `DataNotFoundError` comes back with a nested message (`NM12.md`).
4. `tif1-native>=0.2.1`: the reason for this minimum (huge pages) is gone. The minimum itself is unchanged.
5. `README.md`: the rows on `session_info`, `session_start_time`/`t0_date`, `session_status` and `track_status` look out of date from
   before this round. I did not touch them.
6. If NM2, NM3, NM11, NF1 or NF6 land, the changelog and `AGENTS.md` need their own lines.

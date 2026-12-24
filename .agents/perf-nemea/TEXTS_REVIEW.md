# Are the Nemea texts true?

24 December 2026, 12:40 IST. Tree: `nemea/integ`, uncommitted diff against `702b260`, `src` as of 12:31 IST. By reading only: no
test, script or benchmark was run. The texts were compared with the code and with `.agents/perf-nemea/`.

**Verdict: 6 texts are wrong (1 to 6) and 2 leave out a cost (7, 8). The rest is small.** Line numbers are those of the tree
before any correction, so apply the corrections of one file from the bottom up.

## Wrong

### 1. `docs/concepts/caching-strategy.mdx:29`: a single lap without `load()`

`Session._get_telemetry_df_for_ref` (`src/tif1/core.py:7893-7902`) builds a driver's first lone lap from its cached payload
without `load()` too. Only the second lap reads the row. The sentence in `702b260` was too general already. This
round narrowed it to "without `session.load()`", a case in which it is wrong.

Wrong:

> - A single lap (`lap.get_telemetry()`) without `session.load()` reads its driver's frame-tier row and memoizes every lap of that driver. Later laps of the same driver are memo hits. After `session.load()`, the first single lap of a driver usually comes from its cached payload. The second lap reads the row. Refer to [Lazy telemetry](/concepts/sessions#lazy-telemetry).

Correct:

```mdx
- The first single lap (`lap.get_telemetry()`) of a driver usually comes from its cached payload, with or without `session.load()`. The second lap reads the frame-tier row of the driver, which holds every lap. Later laps of the same driver then come from memory. Refer to [Lazy telemetry](/concepts/sessions#lazy-telemetry).
```

### 2. `docs/architecture.mdx:42` and `docs/api-reference/models.mdx:3636`: "Only their `to_pandas()` methods import pandas"

`PolarsEvent.get_session()` and the methods that use it (`get_race()`, `get_qualifying()`, ...) call `tif1.get_session` without
`lib` (`src/tif1/event_polars.py`, `get_session`). The configured library answers, and its default is `"pandas"`
(`src/tif1/config.py:106`). So `session.event.get_race()` on a polars session imports pandas and returns a pandas session.
`NM7.md` says the same under "Open question for the owner".

`docs/architecture.mdx:42`, correct:

```mdx
- `tif1.models_polars` and `tif1.event_polars`: the polars versions of the models and of the event row. They import pandas in their `to_pandas()` methods only. The session methods of the event, such as `event.get_race()`, open a session with the configured library, which is pandas by default.
```

`docs/api-reference/models.mdx:3636`: replace the sentence "Only their `to_pandas()` methods import pandas." with:

```mdx
They import pandas in their `to_pandas()` methods only. The session methods of `PolarsEvent`, such as `event.get_race()`, open a session with the configured library, which is pandas by default.
```

### 3. `CHANGELOG.md:540`: "A forked process now opens its own connections, threads and cache."

True for the network code and for `get_cache()`. Not true for a pandas session that the child inherits after `load()`: the driver
rows that it did not read yet keep the parent's cache object (`LazyDriverFrameSource._cache`, `src/tif1/cache.py:1488`, used
at 1534, 1557 and 1833), and `stream_telemetry_frame_rows` (`cache.py:3434`) reads on that object's connection without a check of
the process. `reviews/FINAL2.md`, point A, says the same.

Wrong:

> cache. A forked process now opens its own connections, threads and cache.

Correct:

```markdown
  cache. A forked process now opens its own connections, threads and cache. One
  part is left: a pandas session that a worker inherits without pickling (a
  global, or an argument of `multiprocessing.Process`) still reads the driver
  rows that it had not read yet through the cache connection of its parent. A
  session sent through a `Pool` or a `ProcessPoolExecutor` is pickled and does
  not have this limit.
```

(If `LazyDriverFrameSource` gets a check of the process, the old sentence is right.)

### 4. `CHANGELOG.md:354`: "4.4 ms instead of 6.7 ms" has the wrong start value

6.7 ms is the tree with NM9 and without NF5 (`NF5_box_nm9.json`: `nm9` 6.71, `nm9_nf5` 4.43). No user had that tree. NM9 is in this
same section, two lines above. `NF5.md` ("Changelog text", NM9 and NF5 together) gives 7.9 -> 4.4, and its split of the control
adds up to 7.8 (`pick_drivers` 3.9, `pick_fastest` 0.7, `get_telemetry` 3.2).

Wrong:

> - Without `load()`, selecting a driver's fastest lap and reading its telemetry
>   on a cached pandas session takes 4.4 ms instead of 6.7 ms. The time of the
>   whole script does not change measurably.

Correct:

```markdown
- Without `load()`, selecting a driver's fastest lap and reading its telemetry
  on a cached pandas session takes 4.4 ms instead of 7.9 ms, together with the
  faster selection above. The time of the whole script does not change
  measurably.
```

`.agents/perf-nemea/RESULTS.md:26` has the same number under "Control: `702b260`". Correct:

```markdown
| NF5 | cheaper pick then telemetry | ship | 6.7 -> 4.4 on top of NM9; 7.9 -> 4.4 for both together |
```

### 5. `COMPATIBILITY.md:146-147` and `docs/concepts/sessions.mdx:742`: the condition on polars

Both say that a polars `load()` reads no telemetry only when the frame cache holds every lap. That condition is for
`telemetry="eager"` only (`core.py:1860`, `_polars_telemetry_load_pending`). The default lazy `load()` never reads a row.
`docs/concepts/caching-strategy.mdx:30` and `AGENTS.md` say it right, so the texts contradict each other. The eager pandas `load()`
has the same condition (`core.py:1822-1857`).

`COMPATIBILITY.md:146-147`, wrong:

> - **Warm cache.** With either setting, `load()` reads no telemetry from the
>   cache (on polars: when the frame tier holds every lap). A driver's first

Correct:

```markdown
- **Warm cache.** The default `load()` reads no telemetry from the cache. The
  eager `load()` reads none either when the frame tier holds every lap. A driver's first
```

`docs/concepts/sessions.mdx:742`, wrong:

> On a warm cache, the work moves from `load()` to the first lap access, with either value. For a polars session, this is true when its frame cache holds every lap. The cache has one payload

Correct:

```mdx
On a warm cache, the work moves from `load()` to the first lap access. For `telemetry="eager"`, this is true when the frame cache holds every lap. The cache has one payload
```

### 6. `CHANGELOG.md:526-528`: `list_team_names` did not raise `KeyError`

Without rows, the old code raised `KeyError` in `_match_driver` and `_match_team` only (`plotting.py:922` and `:955` in `702b260`).
`list_team_names`, `list_driver_names`, `list_driver_abbreviations` and `get_driver_color_mapping` went over an empty mapping and
returned an empty list or dict, without an error. `v0.11.3` has the same code. `NM12.md:104` has the same mistake.

Wrong:

> - The driver and team lookups of `tif1.plotting` (`get_driver_color`,
>   `list_team_names`, ...) raised `KeyError` on a polars session. They now work,
>   and they do not import pandas there.

Correct:

```markdown
- On a polars session, the driver and team lookups of `tif1.plotting`
  (`get_driver_color`, `get_team_color`, ...) raised `KeyError`, and the lists
  (`list_team_names`, `get_driver_color_mapping`, ...) were empty. They now
  work, and they do not import pandas there.
```

## A cost is missing

### 7. `CHANGELOG.md:329-330`: the combined paragraph names only the memory that got better

`combined_pandas.json`, flow `car_data_all`: peak memory 375 -> 426 MB, lower in 0 of 8 pairs (`RESULTS.md` says it: "NM3").

Wrong:

> `car_data` of every driver and repeated driver telemetry takes 408 instead of
> 523 ms on pandas (8 of 8). A script with the `tif1.utils` time helpers takes

Correct:

```markdown
`car_data` of every driver and repeated driver telemetry takes 408 instead of
523 ms on pandas (8 of 8), but its peak memory is 426 instead of 375 MB. A
script with the `tif1.utils` time helpers takes
```

### 8. `CHANGELOG.md:350`: the loop on an empty cache costs time on a slow link

`NM10_REVIEW.md`, 12 drivers, simulated: 13.1 against 12.1 s at 60 KB/s, 6.3 against 5.9 s at 125 KB/s, equal at 500 KB/s.
`CB2.md`, Optional 1: at 1 Mbit/s no gain, two files fetched twice. The code still has the 3 s limit
(`src/tif1/first_wave.py:70` and `:207`).

Wrong:

> cost: a loop that stops early leaves up to 8 files of about 60 KB unread.

Correct:

```markdown
  cost: a loop that stops early leaves up to 8 files of about 60 KB unread. On
  a slow link (1 Mbit/s or less, simulated) there is no gain: a loop over 12
  drivers takes 0.4 to 1 s longer, and one or two files are fetched twice.
```

## Small

### 9. `CHANGELOG.md:520`: "433 KB on pandas and 535 KB on polars" is in no report

`NM12.md` measured 0.41-0.43 MB and 0.50-0.53 MB. `COMPATIBILITY.md` and `docs/concepts/sessions.mdx` say 0.4 to 0.5 MB. Correct:

```markdown
  (about 0.4 MB on pandas and 0.5 MB on polars for one lap of a race), but no
```

### 10. `CHANGELOG.md:541-542`: this fault was in no release

The hang came with `ea9821c` (23 December 2026), which is not in `v0.11.3`. `RESULTS.md`, `DECISIONS.md` and `CB3.md` say "in no
release", and `CB4.md` says that every entry is judged against v0.11.3. Delete these two lines:

> - A polars script could hang for ever when it used a telemetry frame while the
>   background writer stored that same frame in the cache.

The causes of the other entries are in the tag, by reading: the slice of `pick_driver`, the plotting lookups, `delta_time`,
`getpid` in the finalizer of the cache, the loops over the lap table of the memo, and the integer channels without a copy.
They stay.

### 11. `CHANGELOG.md:533`: the array edit is a pandas fault

Polars sessions never had it. Correct first line:

```markdown
- On pandas, a change to the array of a column of `laps.pick_driver(...)`, such as
```

### 12. `CHANGELOG.md`, the entry "On a computer with fragmented memory, the first `session.results` ...": the time can move

`NF1.md`, "Where the cost moves": when the next step builds a text column with pyarrow, that step pays (`results` 32.5 -> 7.5, then
`pick_drivers` 2.8 -> 17.7, laptop, small probe; NM9 has since removed that one from `pick_drivers`). Add at the end of the entry:

```markdown
  A later step that builds a text column with pyarrow, for example a filter on
  a text column, can pay a part of that time instead.
```

### 13. `AGENTS.md:31`: one hook is missing from the list

`session_bundle.py` registers `_after_fork_in_child` as well (it clears `_bundles`). Replace "`async_fetch`, `first_wave` and
`http_session` register `_after_fork_in_child` hooks that forget the parent's pools, connections, slots and locks," with:

```markdown
`async_fetch`, `first_wave`, `http_session` and `session_bundle` register `_after_fork_in_child` hooks that forget the parent's pools, connections, slots, downloads and locks,
```

After "it commits every write)" add, for the same reason as point 3:

```markdown
; the unread driver rows of an inherited pandas session (`LazyDriverFrameSource._cache`) still read through the parent's cache object
```

### 14. `tools/perf/README.md:39-40`: "they found five faults"

`RESULTS.md` lists seven faults, and six of its rows name CB1 or CB2. "Needs about 8 GB" is in no report and not in the docstring of the
script; the reports only say that the test server has 8 GB. Correct:

```markdown
  proxies, pickling, forked workers, exit, imports. Run them after every merge of changes: they found six of the
  seven faults in `.agents/perf-nemea/RESULTS.md`, which no test of a single change saw.
```

### 15. `.agents/perf-nemea/RESULTS.md:50-51`: more changed after the measurement than two edits

The combined runs are from 12:05 IST. `src` changed again at 12:31 IST (`DECISIONS.md`, 12:32 IST): new fork hooks, and
`_holds_lone_lap` now compares two clocks for each driver (`models_polars.py:3482`). That comparison runs in the polars
`driver_loop` (217 -> 171) and in NM5's 75 -> 32, and nobody timed it. Correct:

```markdown
All 18 changes and fixes, 8 pairs, 12:05 IST (`combined_pandas.json`, `combined_polars.json`), before the edits of
12:14 IST and the fixes of 12:32 IST. 12:14: FL1 lost its lap-join shortcut (122.7 against 122.5 ms on its own) and FL2 no
longer reads a held row twice. 12:32: the fork hooks, and a check of the lap clock for each lone lap on polars (not timed). Wall
```

`RESULTS.md`, row NM5, says "final tree on the test server": write "combined tree of 12:05 IST on the test server".

### 16. `.agents/perf-nemea/INTEGRATION.md:14`: NM5 changed again

Correct:

```markdown
- NM5: laps read before `load()` do not count as a loop; a lap whose clock is unknown, or differs from the table as loaded, is read
  from the stored row.
```

### 17. `.agents/perf-nemea/CB1.md:72`: an open mark in a table

The line `@@ROWS@@` is still there. Delete it.

## Checked and right

- Fork handling, apart from 3 and 13: the commit before the fork, the wait of at most `_FORK_LOCK_WAIT_S`, `_forked_parent`,
  `_open_after_fork`, `renew_locks_after_fork`, `hand_over_cache` and `adopt_cache` do what `AGENTS.md:31` and the pickling
  paragraph say. The three `--cases` names exist.
- `_loaded_lap_clock` on both backends, as `AGENTS.md` describes it.
- FL1: no text claims the removed join shortcut, and the shortcut is not in `src`. 190 -> 140 and 22 -> 15 were timed with it.
  `RESULTS.md` says so for the loop; the shortcut alone gained 0.2 ms there.
- NM3: six drivers, about 80 MB, second request 47 -> 56 ms, third 51 -> 18 ms: code (`_MERGED_ROWS_HELD`), `DECISIONS.md` and
  changelog agree.
- FL2: three rows alone, four at the fourth driver, the rest at the eighth; 5%, 70% and 138 MB, 4 ms, 8 ms.
- The other numbers of the changelog section (NM1, NM4 to NM10, NF1 to NF4, NF6 and the combined walls) are in the reports.
- `PolarsEvent`: each difference in the changelog, `COMPATIBILITY.md` and the docs matches the class.
- `native/README.md`: nothing in `src` calls `lz4_frame_decompress_into`.
- The new links (`/concepts/sessions`, `#event`, `#lazy-telemetry`) have their page and heading. The new code blocks are closed
  and name their language.

## Not checked

Docs pages that this change does not touch, apart from a search for `session.event`, pickling, forks and driver rows. The code blocks
were read, not run. The rendering in Mintlify.

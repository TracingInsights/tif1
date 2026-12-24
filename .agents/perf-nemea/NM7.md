# NM7: `session.event` on polars without pandas

24 December 2026.

## Hypothesis

`session.event` returned the pandas `Event` on both backends. On a polars session the first read
imported pandas (about 320 ms), often only for `session.event["EventName"]` in a chart title.
A pandas-free event removes that import.

The task started as a prototype. `REVIEW.md` (integrator, 24 December) says that the owner approved
the change of class on polars sessions and asks for shipping quality. This report follows that note.

## What changed

- `src/tif1/event_polars.py` (new): `PolarsEvent`, one schedule row in a dict. It imports only the
  standard library and `tif1.events`.
- `core.py::Session.event`: a polars session returns `PolarsEvent`, built from `Session._event_row()`.
  A pandas session runs the same code as before.
- `core.py::Session._pandas_event` (new, private): the pandas `Event` on either backend.
  `Session.date` and `_scheduled_start_utc_ns_pandas` read it, so their answers do not change.
- `tests/unit/test_nemea_nm7.py` (new).
- `tools/perf/nemea_nm7_event.py` (timing flows) and `tools/perf/nemea_nm7_parity.py` (value sweep
  and the table of differences).

`event_frames.py` and `events.py` are not changed. `tif1.get_event()` still returns the pandas
`Event`: it has no session, so it has no backend to follow.

## Measurements

Fresh process, warm cache, offline, polars, 8 interleaved pairs, no pause. Medians in ms.

| Flow | Step | Control | Candidate | Pairs won |
| --- | --- | --- | --- | --- |
| `get_session` + `event` | process wall | 590.5 | 230.0 | 8 |
| | `session.event`, first | 360.0 | 1.0 | 8 |
| | `session.event`, second | 0.5 | 0.1 | 8 |
| load + fastest lap + chart title | process wall | 626.2 | 281.0 | 8 |
| | title, first | 355.0 | 1.1 | 8 |
| the same without the title (floor) | process wall | 274.1 | 257.8 | 5 |
| `event` of 8 sessions | process wall | 561.7 | 211.5 | 8 |
| | 8 events, first | 331.3 | 1.3 | 8 |

The floor flow does not run the changed code. Its 16 ms difference is noise, and so are the
`get_session` differences (143.9 -> 155.2 in one flow, 164.7 -> 148.9 in another). The win is far
above that noise, so I ran no A/A arm.

These numbers come from the laptop (32 threads), before the rule to measure on the sandbox. I kept them:
8 of 8 pairs and far above 10%. `FLOOR.md` shows the same size of cost: 256 ms for a plain pandas import on
the sandbox. After the A/B I added methods for the review (`values`, `__array__`, `__getstate__`, the
`Mapping` registration at import) and lint fixes. I did not repeat the A/B for them.

Pandas session, same `get_session` + `event` flow, 8 pairs: wall 506.8 -> 528.3 (4 of 8 won), `event`
18.6 -> 13.4 (6 of 8), second read 0.5 -> 0.5. The code of this path is the same, so this is noise.

Where there is no gain:

- pandas sessions;
- a polars script that loads pandas anyway, for example through `to_pandas()`;
- `session.date`. It still returns a `pd.Timestamp` and still imports pandas on a polars session.

### Checks

- Value sweep on the final code (sandbox): 1,377 events (every packaged season, 1950-2026, both backends from 2018), 0
  differences. It compares labels, order, values, types, UTC offsets, `name`, `year`, `is_testing`,
  the printed text, `to_pandas()`, and `get_session_name`/`get_session_date` for 17 identifiers with
  their errors. `Timestamp` counts as `datetime` and `NaT` as `None`.
- Parity digest, polars (laptop, after the last edit of `core.py`): 0 of 131 surfaces differ. The digest does not read `session.event`, so it
  only shows that nothing else moved. The pandas digest was not run.
- Unit tests on the final code: 615 passed (sandbox). Files: `test_nemea_nm7`, `test_polars_without_pandas`,
  `test_events`, `test_events_backend`, `test_compatibility_coverage`, `test_session_state`,
  `test_coverage_core`, `test_core_surface_coverage`, `test_schedule_polars`,
  `test_get_session_resolution`, `test_q20_cli_contracts`.
- On the final code (laptop, 09:45 IST): `ruff check` and `ruff format` on my five files, and `ty check` on
  `src/tif1`, are clean.
- Uses inside tif1: the charts load a pandas session. `charts._common.event_name` and
  `plotting._get_session_year` work with a `PolarsEvent` (tested). The other reads are
  `event["EventName"]`, `event.year` and `event["EventDate"].year`, which work. The CLI,
  `fastf1_compat`, `jupyter` and the results code do not read `session.event`. Every use in `docs/`
  is one of these forms or `event.Session1`/`event.Session1Date`, which also work.

## Uses that behave differently on a polars session

`tools/perf/nemea_nm7_parity.py uses` generates the full table with both answers. In short:

| Use | pandas `Event` | `PolarsEvent` |
| --- | --- | --- |
| `isinstance(e, pd.Series)`, `isinstance(e, tif1.events.Event)` | `True` | `False` (it is a `collections.abc.Mapping`) |
| `e["EventDate"]`, `e["Session5DateUtc"]`, `e.get_session_date(...)` | `Timestamp` | `datetime` (same moment, same offset); the difference of two dates is a `timedelta`, not a `pd.Timedelta` |
| `Timestamp`-only methods: `.day_name()`, `.tz_localize()`, `.value` | work | `AttributeError` |
| a missing date | `NaT` | `None` (so `<` raises `TypeError`, `.year` raises `AttributeError`) |
| **`e == other`** | a Series, one bool per label | one bool for the whole event |
| **`if e:`** | `ValueError` | `True` |
| **`pd.Series(e).name`, row label of `pd.DataFrame([e])`** | the round | `None`, 0 (labels, values and dtypes are the same) |
| `e.keys()`, `e.index` | `pd.Index` | `dict_keys`, `list` (`in` and iteration work) |
| `e.values` | an array | a method, as on `PolarsLap`: `e.values()` |
| **`e[["EventName", "Country"]]`** | a shorter `Event` | a `dict`, as on `PolarsLap`: iterating it gives the labels, not the values |
| `e["A":"B"]` | a shorter `Event` | `KeyError` |
| `e["Country"] = "X"`, `e.Country = "X"` | change the copy | `TypeError`, `AttributeError` (read-only) |
| `.loc`, `.iloc`, `.tolist()`, `.copy()`, `.equals()`, `.isna()`, `.drop()`, `.to_frame()`, `.shape` and the other Series names (196) | work | `AttributeError` that names `to_pandas()` |
| `pd.DataFrame(e)`, `pd.isna(e)`, `np.asarray(e)` | work | `TypeError` that names `to_pandas()` |
| `pd.concat([e, e])` | works | `TypeError` |
| `{k: e[k] for k in e}` | `KeyError` | `KeyError`: iteration gives values in both, but `isinstance(e, Mapping)` is `True` now |
| pickle | gives an `Event` | gives a `PolarsEvent` (every protocol) |

The rows in bold change the answer without an error. All other rows keep the value, change only its
type, or raise.

Same as before: `e["EventName"]`, `e.EventName`, `e.get()`, `in`, `len()`, iteration over the values,
`items()`, `dict(e)`, `{**e}`, `to_dict()`, `year`, `name`, `is_testing()`, `get_session_name()`,
`get_session()`, `get_race()` and the other `get_*` methods, `copy.copy`, and the printed text
(except `None` for `NaT`).

## Answers to `REVIEW.md`

1. Changelog lists every use that differs: fixed.
2. `pd.Series(event)` and `pd.DataFrame([event])` lost the labels: fixed with `Mapping.register(PolarsEvent)`.
   Labels, values and dtypes equal the pandas `Event`'s, also for two events and for a testing event with
   three sessions. Only the name (round) is lost, see the table. `dict(e)`, `{**e}`, `Series.map(e)`,
   `Series.replace(e)` and iteration give the same answers. `orjson` and `json` refuse both classes.
   `pl.DataFrame([e])` works now and raised for the pandas `Event`. The `isinstance(..., Mapping)` checks in
   tif1 are about laps, drivers and payloads, so none receives an event.
3. `pd.DataFrame(event)` was a third silent loss (rows 0 to 29 instead of the labels), and `pd.isna(event)` gave
   one `False`. Both raise a clear `TypeError` now, through `__array__`.
4. `pickle` protocols 0 and 1: fixed with `__getstate__`.
5. The open marks for pandas timings, tests and lint: filled in.
6. Tests for points 2 to 4: added.
7. Second pass, optional points: the `Mapping` that iterates over values is in the table, and
   `np.asarray(event)` is in the changelog.

## Verdict

SHIP, on the approval recorded in `REVIEW.md`. The first `session.event` of a polars process falls
from 360 to 1 ms, and a script with one chart title from 626 to 281 ms, in 8 of 8 pairs.

## Changelog text

> **Changed:** on a polars session (`lib="polars"`), `session.event` returns a `PolarsEvent` instead of
> the pandas `Event`, and no longer imports pandas (first read 360 ms -> 1 ms). Labels, order, attribute
> access, `get`, `in`, iteration, printed text and the `get_session*` methods are the same. Pandas
> sessions and `tif1.get_event()` do not change. `event.to_pandas()` returns the pandas `Event`. What
> differs on a polars session:
>
> - Dates are `datetime` objects (they were `pd.Timestamp`), so the difference of two dates is a `timedelta`.
>   A missing date is `None` (it was `NaT`).
> - `isinstance(event, tif1.events.Event)` and `isinstance(event, pd.Series)` are `False`.
>   `isinstance(event, collections.abc.Mapping)` is `True`, but iteration still gives the values: generic
>   code should use `keys()`, `items()` or `dict(event)`.
> - `event == other` gives one bool for the whole event, and `if event:` is true (it raised `ValueError`).
> - `keys()` and `index` are not a `pd.Index`, `values` is a method, a list of labels gives a `dict`
>   (iterating it gives the labels, not the values), and a slice of labels raises `KeyError`.
> - The event is read-only.
> - `pd.Series(event)` has no name, and the rows of `pd.DataFrame([event])` are numbered from 0 (both used
>   the round).
> - `pd.DataFrame(event)`, `pd.isna(event)`, `np.asarray(event)`, `pd.concat` and the Series methods (`.loc`, `.iloc`, `.isna()`,
>   `.copy()`, ...) raise an error.
> - A pickled event loads as a `PolarsEvent`.

## Notes for the integrator

- **Export:** `PolarsLap` and the other polars classes are in `tif1.__init__` (`__all__` and the lazy
  table, lines 82 and 183). `PolarsEvent` needs the same two lines:
  `"PolarsEvent": ("tif1.event_polars", "PolarsEvent")`. I did not edit `__init__.py` (out of scope).
- **Docs to update:** `docs/concepts/sessions.mdx` (section `event`), `docs/api-reference/overview.mdx`
  (lines 525 and 956), `docs/migration-from-fastf1.mdx` (line 225), `COMPATIBILITY.md` (line 68), and the
  polars paragraph of `AGENTS.md`. Text: "On a polars session, `session.event` is a `PolarsEvent`: the
  same labels and methods, `datetime` dates, `None` for a missing date. `event.to_pandas()` returns the
  pandas `Event`."
- **Lines for `tools/perf/README.md`:**
  - `nemea_nm7_event.py`: first and second read of `session.event` in a fresh process, with a floor flow. Run
    it with `mycenae_ab.py --survey tools/perf/nemea_nm7_event.py --lib polars --flows event,title,no_event,sweep`.
  - `nemea_nm7_parity.py sweep|uses`: compares `PolarsEvent` with the pandas `Event` for every packaged event
    (`sweep`), or prints the table of uses that differ (`uses`). Needs no cache.
- **Open question for the owner:** `session.event.get_race()` on a polars session returns a session with
  the default backend (pandas), as before. Passing the session's backend on is one line, but it changes
  another public answer, so I left it.
- **Possible follow-ups:** `get_event(..., lib="polars")`, as `get_event_schedule` has, and a stdlib
  `session.date` on polars, as `t0_date` is.
- **Duplication:** the `get_session*` methods exist in `Event` and in `PolarsEvent`. A shared base class
  would remove about 50 lines, but it changes the bases of the pandas `Event`, which had to stay
  unchanged. The tests compare the two classes.
- **Overlap:** the edits in `core.py` are at `Session.event`, one line in `Session.date` and one line in
  `_scheduled_start_utc_ns_pandas`.
- `tools/perf/nemea_survey.py:215` fails ruff (`unnecessary-comprehension`). It is not my file.
- Not run: the whole unit suite, the property suite, the perf gate, the pandas parity digest (the pandas
  branch of `Session.event` makes the same call as before), Pyodide, Windows.

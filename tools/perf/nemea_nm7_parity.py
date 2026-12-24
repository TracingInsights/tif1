"""Nemea NM7: the event of a polars session against the pandas ``Event``.

``sweep``: every event of every packaged season, on each schedule backend: labels and
their order, values and types (``Timestamp`` -> ``datetime``, ``NaT`` -> ``None``),
``name``, ``year``, ``is_testing`` and ``get_session_name``/``get_session_date`` with
their errors.
``uses``: evaluates a list of expressions on both objects and prints a markdown table of
those that answer differently (``--all`` prints every expression).

Usage: PYTHONPATH=<tree>/src TIF1_OFFLINE_MODE=true python tools/perf/nemea_nm7_parity.py sweep|uses
"""

import argparse
import copy
import pickle
from datetime import datetime

import pandas as pd

import tif1
from tif1 import events
from tif1.event_polars import PolarsEvent

IDENTIFIERS = (1, 2, 3, 4, 5, 6, "FP1", "FP2", "FP3", "Q", "S", "SQ", "SS", "R", "Race", "x", None)

USES = """\
e["EventName"]
e.EventName
e.year
e.name
e["EventDate"].year
e["EventDate"].strftime("%d %B %Y")
e["EventDate"]
e["Session5DateUtc"]
e["Session5Date"]
e["EventDate"] < pd.Timestamp("2030-01-01")
e["EventDate"] + pd.Timedelta(days=1)
e["EventDate"].day_name()
e["EventDate"].tz_localize("UTC")
e["EventDate"].value
old["Session5Date"]
undated["EventDate"]
undated["EventDate"] < datetime(2030, 1, 1)
undated["EventDate"].year
pd.isna(undated["EventDate"])
e["Nope"]
e.Nope
e.get("Nope", 1)
e.get("EventName")
"EventName" in e
len(e)
list(e)
list(e.keys())
e.keys()
list(e.items())[1]
dict(e)["Country"]
{**e}["Country"]
e.to_dict()["Country"]
e.is_testing()
e.get_session_name("Q")
e.get_session_date("Q")
e.get_session_date("Q", utc=True)
old.get_session_date("R")
old.get_session_date("R", utc=True)
undated.get_session_date("R", utc=True)
test.get_session_date(1)
e.get_race().name
e.get_session("Q").lib
isinstance(e, pd.Series)
isinstance(e, events.Event)
type(e).__name__
e == e
bool(e == e)
e == "Monaco"
bool(e)
hash(e)
e.equals(e)
e.index
"Session5" in e.index
e.values
e.tolist()
e[0]
e.iloc[0]
e.loc["EventName"]
e[["EventName", "Country"]]
e["EventName":"Session1"]
e.copy()
copy.copy(e)["Country"]
copy.deepcopy(e)["Country"]
pickle.loads(pickle.dumps(e))["Country"]
type(pickle.loads(pickle.dumps(e))).__name__
e.isna().sum()
e.dropna()
e.drop("Country")
e.filter(like="Session")
e.to_frame().shape
e.to_json()[:20]
e.shape
e.dtype
pd.DataFrame([e]).columns[0]
pd.DataFrame([e]).index[0]
pd.Series(e).index[0]
pd.Series(e).name
pd.DataFrame(e).index[0]
pd.isna(e)["EventName"]
pd.concat([e, e]).shape
repr(e)
e._repr_html_()
e.__setitem__("Country", "X")
setattr(e, "Country", "X")
"""


def polars_event(event) -> PolarsEvent:
    """The polars event of the schedule row ``event`` was built from."""
    year, name, backend = event._year, event._event_name, event._backend
    return PolarsEvent(year, name, events._event_row(year, name, backend), backend)


def as_stdlib(value):
    """The stdlib value the polars event holds for ``value`` (NaT -> None)."""
    if value is pd.NaT:
        return None
    return value.to_pydatetime() if isinstance(value, pd.Timestamp) else value


def answer(fn):
    """``fn()`` as comparable text: its type and value, or the exception."""
    try:
        value = as_stdlib(fn())
    except Exception as exc:  # exceptions are part of the compared behaviour
        return type(exc).__name__, str(exc)
    return type(value).__name__, repr(value)


def sweep() -> None:
    checked = different = 0
    for year in range(1950, 2027):
        for backend in ("fastf1", "ergast") if year >= 2018 else ("ergast",):
            for name in events._get_events_cached(year, backend):
                old = events._get_event_for_year(year, name, backend)
                new = polars_event(old)
                expected = [(k, type(v), v) for k, v in ((k, as_stdlib(v)) for k, v in old.items())]
                pairs = {
                    "items": (expected, [(k, type(v), v) for k, v in new.items()]),
                    "offsets": (
                        [v.utcoffset() for v in old if isinstance(v, datetime) and v.tzinfo],
                        [v.utcoffset() for v in new if isinstance(v, datetime) and v.tzinfo],
                    ),
                    "meta": (
                        (old.name, old.year, old.is_testing(), len(old)),
                        (new.name, new.year, new.is_testing(), len(new)),
                    ),
                    # pandas pads a column of NaT differently: compare the words there.
                    "repr": (repr(old), repr(new))
                    if "NaT" not in repr(old)
                    else (repr(old).replace("NaT", "None").split(), repr(new).split()),
                    "to_pandas": (True, new.to_pandas().equals(old)),
                }
                for i in IDENTIFIERS:
                    pairs[f"name {i}"] = tuple(
                        answer(lambda e=e, i=i: e.get_session_name(i)) for e in (old, new)
                    )
                    for utc in (False, True):
                        pairs[f"date {i} {utc}"] = tuple(
                            answer(lambda e=e, i=i, u=utc: e.get_session_date(i, utc=u))
                            for e in (old, new)
                        )
                checked += 1
                for label, (a, b) in pairs.items():
                    if a != b:
                        different += 1
                        if different <= 20:
                            print(f"DIFF {year} {backend} {name} {label}: {a!r} != {b!r}"[:400])
    print(f"{checked} events checked, {different} differences")


def uses(show_all: bool) -> None:
    events_of = {
        "e": events.get_event(2025, 8),
        "old": events.get_event(1998, 6),
        "test": events.get_event(2025, "Pre-Season Testing"),
    }
    scopes = []
    for wrap in (lambda e: e, polars_event):
        scope = {k: wrap(v) for k, v in events_of.items()}
        scope.update(pd=pd, copy=copy, pickle=pickle, datetime=datetime, events=events)
        scopes.append(scope)
    # No packaged event lacks its dates: an event the schedule has no metadata for.
    scopes[0]["undated"] = events._create_event(2025, "Monaco Grand Prix", None)
    row = events._event_row_from_metadata(2025, "Monaco Grand Prix", None)
    scopes[1]["undated"] = PolarsEvent(2025, "Monaco Grand Prix", row)

    def text(expr: str, scope: dict) -> str:
        try:
            value = eval(expr, scope)  # the fixed list above
        except Exception as exc:  # exceptions are part of the compared behaviour
            result = f"{type(exc).__name__}: {exc}"
        else:
            result = f"{type(value).__name__}: {value!r}"
        return " ".join(result.split())

    same = 0
    print("| Use | pandas `Event` | `PolarsEvent` |\n| --- | --- | --- |")
    for expr in USES.splitlines():
        old, new = (text(expr, scope) for scope in scopes)
        same += old == new
        if show_all or old != new:
            print(f"| `{expr}` | {old[:110]} | {'same' if old == new else new[:130]} |")
    print(f"\n{same} of {len(USES.splitlines())} expressions answer the same")
    names = [n for n in dir(pd.Series) if not n.startswith("_") and not hasattr(PolarsEvent, n)]
    print(f"{len(names)} public Series names are missing: {', '.join(names)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("what", choices=["sweep", "uses"])
    parser.add_argument("--all", action="store_true", help="print the equal answers too")
    args = parser.parse_args()
    print(f"tif1 from {tif1.__path__[0]}")
    uses(args.all) if args.what == "uses" else sweep()

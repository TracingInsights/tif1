"""``Session.event`` of a polars session is a pandas-free ``PolarsEvent`` (Nemea NM7).

The values are compared with the pandas ``Event`` of the same schedule row; a fresh
interpreter checks that reading the event imports neither pandas nor numpy.
"""

from __future__ import annotations

import copy
import json
import os
import pickle
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

import tif1
from tif1 import events
from tif1.event_polars import PolarsEvent

pytest.importorskip("polars")

# conventional, sprint, testing (three sessions), Ergast-only and an Ergast-backed new season
EVENTS = [
    (2025, "Monaco Grand Prix", None),
    (2025, "Chinese Grand Prix", None),
    (2025, "Pre-Season Testing", None),
    (1998, "Monaco Grand Prix", None),
    (2024, "British Grand Prix", "ergast"),
]


def _session(year: int, gp: str, backend=None, lib="polars"):
    return tif1.core.Session(year, gp, "Race", enable_cache=False, lib=lib, backend=backend)


def _stdlib(value):
    if value is pd.NaT:
        return None
    return value.to_pydatetime() if isinstance(value, pd.Timestamp) else value


def _pair(year: int, gp: str, backend=None):
    return events.get_event_by_name(year, gp, backend=backend), _session(year, gp, backend).event


@pytest.mark.parametrize(("year", "gp", "backend"), EVENTS)
def test_values_match_the_pandas_event(year, gp, backend):
    old, new = _pair(year, gp, backend)
    assert type(new) is PolarsEvent
    assert isinstance(_session(year, gp, backend, lib="pandas").event, events.Event)

    expected = {key: _stdlib(value) for key, value in old.items()}
    assert list(new.items()) == list(expected.items())
    assert [type(v) for v in new] == [type(v) for v in expected.values()]
    assert list(new.keys()) == list(old.keys())
    assert dict(new) == new.to_dict() == expected
    assert (new.name, new.year, len(new)) == (old.name, old.year, len(old))
    assert new.is_testing() is old.is_testing()
    assert repr(new).split() == repr(old).replace("NaT", "None").split()
    pd.testing.assert_series_equal(new.to_pandas(), old)


@pytest.mark.parametrize("utc", [False, True])
@pytest.mark.parametrize(("year", "gp", "backend"), EVENTS)
def test_session_lookups_match_the_pandas_event(year, gp, backend, utc):
    old, new = _pair(year, gp, backend)

    def answer(event, method, *args, **kwargs):
        try:
            return _stdlib(getattr(event, method)(*args, **kwargs))
        except (KeyError, ValueError) as exc:
            return type(exc), str(exc)

    for identifier in (1, 3, 5, 6, "FP1", "Q", "SQ", "Sprint", "R", "nope", None):
        for method, kwargs in (("get_session_name", {}), ("get_session_date", {"utc": utc})):
            assert answer(new, method, identifier, **kwargs) == answer(
                old, method, identifier, **kwargs
            )


def test_repr_is_the_text_pandas_prints():
    old, new = _pair(2025, "Monaco Grand Prix")
    assert repr(new) == repr(old)


def test_tif1_reads_the_event_of_a_polars_session():
    from tif1.charts._common import event_name
    from tif1.plotting import _get_session_year

    session = _session(2025, "Monaco Grand Prix")
    assert event_name(session) == "Monaco Grand Prix"
    assert _get_session_year(SimpleNamespace(event=session.event)) == 2025


def test_local_dates_keep_the_track_offset():
    event = _session(2025, "Monaco Grand Prix").event
    assert event.Session5Date.utcoffset() == timedelta(hours=2)
    assert event.get_session_date("R") == event["Session5Date"]
    assert event.EventDate.isoformat() == "2025-05-25T00:00:00"


def test_missing_dates_and_unparsed_offsets():
    row = events._event_row_from_metadata(
        2025, "Monaco Grand Prix", {"Session5Date": "2025-05-25 15:00:00", "GmtOffset": None}
    )
    event = PolarsEvent(2025, "Monaco Grand Prix", row)
    assert event["EventDate"] is None
    assert event.get_session_date("R", utc=True) is None
    assert event["Session5Date"] == "2025-05-25 15:00:00"  # as the pandas event keeps it
    assert event.get_session_date("R").isoformat() == "2025-05-25T15:00:00"


def test_container_interface():
    event = _session(2025, "Monaco Grand Prix").event
    assert event.EventName == event["EventName"] == event.get("EventName") == "Monaco Grand Prix"
    assert "Session5" in event
    assert "Monaco Grand Prix" not in event
    assert event.get("Nope", 1) == 1
    assert "EventName" in dir(event)
    assert "Session5" in event.index
    assert event[["EventName", "Country"]] == {
        "EventName": "Monaco Grand Prix",
        "Country": "Monaco",
    }

    for key in ("Nope", 0, ["EventName", "Nope"]):
        with pytest.raises(KeyError):
            event[key]
    with pytest.raises(AttributeError, match="to_pandas"):
        _ = event.iloc
    with pytest.raises(AttributeError):
        event.Country = "x"
    with pytest.raises(TypeError):
        event["Country"] = "x"
    event.to_dict()["Country"] = "x"
    assert event["Country"] == "Monaco"


def test_equality_copy_and_pickle():
    event = _session(2025, "Monaco Grand Prix").event
    assert event == _session(2025, "Monaco Grand Prix").event
    assert event != _session(2025, "Chinese Grand Prix").event
    assert event != "Monaco Grand Prix"
    with pytest.raises(TypeError):
        hash(event)
    pickled = [pickle.dumps(event, protocol) for protocol in range(pickle.HIGHEST_PROTOCOL + 1)]
    for twin in (copy.copy(event), copy.deepcopy(event), *map(pickle.loads, pickled)):
        assert type(twin) is PolarsEvent
        assert twin == event


def test_pandas_reads_the_labels_of_an_event():
    """Iteration gives values, so pandas must take the event for a Mapping, not a list."""
    old, new = _pair(2025, "Monaco Grand Prix")
    old2, new2 = _pair(2025, "Pre-Season Testing")

    series = pd.Series(new)
    assert list(series.index) == list(old.index)
    assert list(series) == list(old)
    for olds, news in (([old], [new]), ([old, old2], [new, new2]), ([old2, old], [new2, new])):
        # The row labels differ: a Series brings its name (the round), a Mapping has none.
        expected = pd.DataFrame(olds).reset_index(drop=True)
        pd.testing.assert_frame_equal(pd.DataFrame(news), expected)
    assert {**new} == dict(new) == new.to_dict()

    # Where pandas would drop the labels, the event raises instead.
    for read in (pd.DataFrame, pd.isna):
        with pytest.raises(TypeError, match="to_pandas"):
            read(new)


def test_get_session_forwards_the_event_and_backend(monkeypatch):
    calls = []
    monkeypatch.setattr(tif1.core, "get_session", lambda *a, **k: calls.append((a, k)))
    event = _session(2024, "British Grand Prix", "ergast").event
    event.get_race()
    event.get_practice(1)
    event.get_session(session_name="Q")
    assert calls == [
        ((2024, "British Grand Prix", name), {"backend": "ergast"})
        for name in ("Race", "Practice 1", "Qualifying")
    ]
    with pytest.raises(ValueError, match="Cannot pass both"):
        event.get_session("Q", session_name="Q")
    with pytest.raises(ValueError, match="missing 1 required argument"):
        event.get_session()
    with pytest.raises(ValueError, match="does not exist"):
        event.get_sprint()


@pytest.mark.parametrize(("year", "gp", "backend"), EVENTS)
def test_session_date_is_unchanged(year, gp, backend):
    polars, pandas = (_session(year, gp, backend, lib).date for lib in ("polars", "pandas"))
    assert type(polars) is type(pandas)
    assert polars is pandas or polars == pandas


_CHILD = """
import json, sys
import tif1

event = tif1.core.Session(2025, "Monaco Grand Prix", "Race", enable_cache=False, lib="polars").event
title = f"{event['EventName']} {event.year} {event.EventDate:%d %B}"
event.get_session_date("Q"), event.get_session_name(1), event.is_testing(), repr(event), list(event)
print(json.dumps([title, [m for m in ("pandas", "numpy", "pyarrow") if m in sys.modules]]))
"""


def test_reading_the_event_imports_no_pandas(tmp_path):
    env = dict(
        os.environ,
        PYTHONPATH=str(Path(tif1.__file__).parents[1]),
        TIF1_CACHE_DIR=str(tmp_path),
        TIF1_OFFLINE_MODE="true",
    )
    done = subprocess.run(
        [sys.executable, "-c", _CHILD], capture_output=True, text=True, env=env, check=False
    )
    assert done.returncode == 0, done.stderr
    assert json.loads(done.stdout) == ["Monaco Grand Prix 2025 25 May", []]

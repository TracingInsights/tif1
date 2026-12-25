"""Paros P10: two pandas imports that a polars script did not need.

1. The testing lookups pick their event without the pandas schedule.
``get_testing_session`` built the pandas ``EventSchedule`` and ``Event`` to find
the test's name, so a polars script (``lib`` set to polars) imported pandas
(~250 ms) for a session that never uses it. ``events._testing_event_name``
picks the same event from the schedule rows; these tests compare it with the
pick from the pandas schedule for every packaged season, keep the errors, and
check in a fresh interpreter that a polars testing session imports no pandas.

2. ``tif1.jupyter`` imported pandas at module level, and ``enable_jupyter_display``
(run on import in a kernel) imported ``tif1.models`` for the pandas ``Driver`` and
``Lap`` cards: ~250 ms in a polars notebook. The pandas cards are now attached when
``tif1.models`` is imported, as the polars cards already were.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import tif1
from tif1 import events as events_mod
from tif1.events import get_event_schedule, get_testing_event, get_testing_session

# 2018-2025 are vendored past seasons; 2026 (two "Pre-Season Testing" weeks)
# has a vendored calendar too, read offline in the unit suite.
YEARS = range(2018, 2027)


def _pandas_pick(year: int, test_number: int, backend=None) -> str:
    """The pick of tif1 0.12.0: the pandas schedule, stable-sorted on EventDate."""
    schedule = get_event_schedule(year, include_testing=True, backend=backend)
    testing = schedule.loc[schedule["EventFormat"] == "testing"]
    testing = testing.sort_values("EventDate", kind="stable")
    if test_number < 1 or test_number > len(testing):
        raise ValueError(f"Testing event number {test_number} does not exist in {year}")
    return str(testing.iloc[test_number - 1]["EventName"])


@pytest.mark.parametrize("backend", [None, "fastf1", "f1timing"])
@pytest.mark.parametrize("year", YEARS)
def test_pick_matches_the_pandas_schedule(year, backend):
    schedule = get_event_schedule(year, include_testing=True, backend=backend)
    count = int((schedule["EventFormat"] == "testing").sum())
    for number in range(count + 2):
        try:
            expected: object = _pandas_pick(year, number, backend)
        except ValueError as exc:
            expected = ("ValueError", str(exc))
        try:
            got: object = events_mod._testing_event_name(year, number, backend)
        except ValueError as exc:
            got = ("ValueError", str(exc))
        assert got == expected, (year, backend, number)
        if isinstance(expected, str):
            event = get_testing_event(year, number, backend=backend)
            assert event.EventName == expected
            assert event.is_testing()
            assert event._backend == backend


def test_pick_orders_by_date_with_missing_dates_last(monkeypatch):
    rows = [
        ("Race", {"EventFormat": "conventional", "EventDate": "2030-03-01T15:00:00"}),
        ("No Date", {"EventFormat": "testing", "EventDate": None}),
        ("Late", {"EventFormat": "testing", "EventDate": "2030-02-20T09:00:00"}),
        ("Early", {"EventFormat": "testing", "EventDate": "2030-02-10T09:00:00"}),
        ("Same Day", {"EventFormat": "testing", "EventDate": "2030-02-10T18:00:00"}),
    ]
    monkeypatch.setattr(events_mod, "_schedule_event_metadata", lambda _year, _backend: rows)
    names = [events_mod._testing_event_name(2030, n, None) for n in (1, 2, 3, 4)]
    # The day decides, as pandas' sort on the day-only EventDate; a tie keeps the row order.
    assert names == ["Early", "Same Day", "Late", "No Date"]
    with pytest.raises(ValueError, match="Testing event number 5 does not exist in 2030"):
        events_mod._testing_event_name(2030, 5, None)


def test_errors_are_unchanged():
    with pytest.raises(ValueError, match="'ergast' backend does not support testing events"):
        get_testing_event(2025, 1, backend="ergast")
    with pytest.raises(ValueError, match="'ergast' backend does not support testing events"):
        get_testing_session(2025, 1, 1, backend="ergast")
    with pytest.raises(ValueError, match="Testing event number 0 does not exist in 2025"):
        get_testing_session(2025, 0, 1)
    with pytest.raises(ValueError, match="Testing event number 2 does not exist in 2025"):
        get_testing_session(2025, 2, 1)
    with pytest.raises(ValueError, match="Invalid session type"):
        get_testing_session(2025, 1, 9)  # three days of testing: no session 9
    with pytest.raises(TypeError):
        get_testing_session(2025, "1", 1)  # as the pandas pick: str < int


@pytest.mark.parametrize("year", [2020, 2025, 2026])
def test_session_is_the_one_the_event_gives(monkeypatch, year):
    calls: list = []
    monkeypatch.setattr("tif1.core.get_session", lambda *a, **k: calls.append((a, k)))
    for number in (1, 2):
        try:
            event = get_testing_event(year, number)
        except ValueError:
            continue
        for day in (1, 2, 3):
            event.get_session(day)
            get_testing_session(year, number, day)
            assert calls[-1] == calls[-2]
    assert calls


_CHILD = r"""
import json
import sys

from tif1.events import get_testing_session

session = get_testing_session(2025, 1, 2)
print(json.dumps({
    "lib": session.lib,
    "gp": session.event_name,
    "session": session.session_name,
    "pandas": "pandas" in sys.modules,
}))
"""


def test_polars_testing_session_imports_no_pandas(tmp_path: Path):
    pytest.importorskip("polars")
    package_root = str(Path(tif1.__file__).resolve().parent.parent)
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([package_root, *filter(None, [env.get("PYTHONPATH")])])
    env["HOME"] = str(tmp_path)
    env["USERPROFILE"] = str(tmp_path)
    env["TIF1_CACHE_DIR"] = str(tmp_path / "cache")
    env["TIF1_OFFLINE_MODE"] = "true"
    env["TIF1_PRELOAD_IMPORTS"] = "0"
    env["TIF1_LIB"] = "polars"
    completed = subprocess.run(
        [sys.executable, "-c", _CHILD],
        capture_output=True,
        text=True,
        encoding="utf-8",
        env=env,
        cwd=tmp_path,
        timeout=300,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    report = json.loads(completed.stdout.strip().splitlines()[-1])
    assert report == {
        "lib": "polars",
        "gp": "Pre-Season Testing",
        "session": "Practice 2",
        "pandas": False,
    }


_JUPYTER_CHILD = r"""
import json
import sys

import tif1.jupyter as jupyter

after_import = "pandas" in sys.modules
jupyter._is_notebook = lambda: True  # a kernel, as far as the module can tell
jupyter.enable_jupyter_display()
report = {"import": after_import, "enable": "pandas" in sys.modules}

from tif1 import core
import polars as pl

report["session_card"] = hasattr(core.Session, "_repr_html_")
summary = jupyter.display_dataframe_summary(pl.DataFrame({"a": [1, 2, 3]}))
report["summary"] = "3 rows" in summary
report["after_polars_summary"] = "pandas" in sys.modules

from tif1.models import Driver, Lap  # a pandas session later in the same notebook

report["pandas_cards"] = [
    "display_driver_info" in Driver._repr_html_.__code__.co_names,
    "display_lap_info" in Lap._repr_html_.__code__.co_names,
]
print(json.dumps(report))
"""


def test_polars_notebook_display_imports_no_pandas(tmp_path: Path):
    pytest.importorskip("polars")
    package_root = str(Path(tif1.__file__).resolve().parent.parent)
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([package_root, *filter(None, [env.get("PYTHONPATH")])])
    env["HOME"] = str(tmp_path)
    env["USERPROFILE"] = str(tmp_path)
    env["TIF1_CACHE_DIR"] = str(tmp_path / "cache")
    env["TIF1_OFFLINE_MODE"] = "true"
    env["TIF1_PRELOAD_IMPORTS"] = "0"
    completed = subprocess.run(
        [sys.executable, "-c", _JUPYTER_CHILD],
        capture_output=True,
        text=True,
        encoding="utf-8",
        env=env,
        cwd=tmp_path,
        timeout=300,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    report = json.loads(completed.stdout.strip().splitlines()[-1])
    assert report == {
        "import": False,
        "enable": False,
        "session_card": True,
        "summary": True,
        "after_polars_summary": False,
        "pandas_cards": [True, True],
    }


def test_enable_attaches_pandas_cards_when_models_are_loaded(monkeypatch):
    import pandas as pd

    from tif1 import jupyter
    from tif1.models import Driver, Lap

    monkeypatch.setattr(jupyter, "_is_notebook", lambda: True)
    monkeypatch.setattr(jupyter, "_display_enabled", False)
    for cls in (Driver, Lap):  # restored after the test (the value may be inherited)
        monkeypatch.setattr(cls, "_repr_html_", None, raising=False)
    monkeypatch.setattr("tif1.core.Session._repr_html_", None, raising=False)
    jupyter.enable_jupyter_display()
    assert jupyter._display_enabled
    assert "display_driver_info" in Driver._repr_html_.__code__.co_names
    assert "display_lap_info" in Lap._repr_html_.__code__.co_names
    # A pandas frame still gets its summary with the memory of its values.
    summary = jupyter.display_dataframe_summary(pd.DataFrame({"a": ["x" * 10] * 4}))
    assert "4 rows × 1 columns" in summary


# 3. A session_laptimes.json that every CDN refused is not asked for twice.

_GP = "Monaco%20Grand%20Prix"
_PREFIX = f"2026/{_GP}/Race/"
_DRIVER_LAPS = {"lap": [1, 2], "time": [80.5, 80.1]}


def _cold_session(lib: str = "pandas"):
    from tif1 import core
    from tif1.cache import clear_lap_cache

    clear_lap_cache()
    session = core.Session(2026, "Monaco Grand Prix", "Race", True, lib)
    session._memo.has_session_data = False  # cold: the fetches skip cache reads
    return session


def _record(monkeypatch) -> list[list[str]]:
    from tif1 import core

    calls: list[list[str]] = []

    async def fake(requests, **kwargs):
        calls.append([request[3] for request in requests])
        assert kwargs.get("use_cache") is False
        return [None if r[3] == "session_laptimes.json" else dict(_DRIVER_LAPS) for r in requests]

    monkeypatch.setattr(core, "fetch_multiple_async", fake)
    return calls


_REQUESTS = [({"driver": code}, f"{code}/laptimes.json") for code in ("VER", "LEC")]


@pytest.mark.parametrize("lib", ["pandas", "polars"])
@pytest.mark.parametrize("verdict", [False, True])
async def test_async_laptimes_skip_a_file_missing_everywhere(monkeypatch, lib, verdict):
    from tif1.cache import get_cache

    if lib == "polars":
        pytest.importorskip("polars")
    session = _cold_session(lib)
    if verdict:  # what fetch_json_async records after a 404 on every CDN
        get_cache().record_missing(f"{_PREFIX}session_laptimes.json")
    calls = _record(monkeypatch)
    results, _ = await session._fetch_laptime_payloads_async(_REQUESTS, operation="test")
    expected = [] if verdict else [["session_laptimes.json"]]
    assert calls == [*expected, ["VER/laptimes.json", "LEC/laptimes.json"]]
    assert [result["lap"] for result in results] == [[1, 2], [1, 2]]


@pytest.mark.parametrize("verdict", [False, True])
def test_sync_laptimes_skip_a_file_missing_everywhere(monkeypatch, verdict):
    from tif1.cache import get_cache

    session = _cold_session()
    if verdict:
        get_cache().record_missing(f"{_PREFIX}session_laptimes.json")
    calls = _record(monkeypatch)
    results, _ = session._fetch_laptime_payloads(_REQUESTS, operation="test")
    expected = [] if verdict else [["session_laptimes.json"]]
    assert calls == [*expected, ["VER/laptimes.json", "LEC/laptimes.json"]]
    assert [result["lap"] for result in results] == [[1, 2], [1, 2]]


def test_no_cache_means_no_verdict(monkeypatch):
    from tif1 import core

    session = core.Session(2026, "Monaco Grand Prix", "Race", False, "pandas")
    monkeypatch.setattr(core, "get_cache", lambda: pytest.fail("the cache is off"))
    assert session._session_laptimes_known_missing() is False

"""Mycenae M15: ``get_fastest_laps_tels`` builds its frame in one typed pass and reuses it.

The one-pass build must equal the generic assembly for every payload it
takes, decline the others, and repeated calls must return equal frames that
share nothing a caller can change.
"""

from __future__ import annotations

import math
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import polars as pl
import pytest
from pandas.testing import assert_frame_equal

import tif1
from tif1.core import Session
from tif1.core_utils import merged_telemetry
from tif1.core_utils.json_utils import DictionaryChannel

LIBS = ("pandas", "polars")


def _payload(n: int, seed: int, **changes: Any) -> dict[str, Any]:
    """A natively decoded lap payload; ``name=None`` drops a channel."""
    rng = np.random.default_rng(seed)
    floats = ("rpm", "speed", "throttle", "distance", "rel_distance", "x", "y", "z")
    payload: dict[str, Any] = {
        "time": np.round(np.cumsum(rng.random(n)), 3),
        **{name: rng.random(n) * 300 for name in floats},
        **{name: rng.random(n) for name in ("acc_x", "acc_y", "acc_z")},
        "gear": rng.integers(0, 9, n),
        "drs": rng.integers(0, 14, n),
        "brake": rng.integers(0, 2, n),
        "driver_ahead": DictionaryChannel(
            rng.integers(-1, 3, n).astype(np.int32), ["1", "None", f"{seed}"]
        ),
        "distance_to_driver_ahead": np.where(rng.random(n) < 0.3, np.nan, rng.random(n)),
        "dataKey": "scalar",
    }
    payload.update(changes)
    return {name: values for name, values in payload.items() if values is not None}


def _laps(lib: str, *, unknown: tuple[str, ...] = ()) -> Any:
    codes = ["VER", "NOR", "LEC"]
    starts = [None if c in unknown else 3600.5 + i for i, c in enumerate(codes)]
    laps = pd.DataFrame(
        {
            "Driver": codes,
            "LapNumber": [3.0, 4.0, 5.0],
            "LapTime": pd.to_timedelta([80.0, 81.0, 82.0], unit="s"),
            "LapStartTime": pd.to_timedelta(starts, unit="s").astype("timedelta64[ns]"),
            "LapStartDate": pd.Series(
                [pd.Timestamp("2025-04-13 15:00:00.123"), pd.NaT, pd.Timestamp("2025-04-13 15:01")]
            ).astype("datetime64[ns]"),
        }
    )
    if lib == "pandas":
        return laps
    return pl.DataFrame(
        {
            name: pl.Series(name, laps[name].to_numpy())
            if name != "Driver"
            else pl.Series(name, codes)
            for name in laps.columns
        }
    )


def _session(lib: str, laps: Any = None) -> Session:
    session = Session(2025, "Bahrain Grand Prix", "Race", enable_cache=False, lib=lib)
    session._laps = laps
    # Without laps the session clock would ask for the drivers' laptime payloads.
    unknown: Any = lambda _driver: None  # noqa: E731
    session._get_or_derive_driver_laptime_payload = unknown
    return session


def _entries(**changes: Any) -> list[tuple[str, int, dict[str, Any]]]:
    return [
        ("VER", 3, _payload(40, 1)),
        ("NOR", 4, _payload(1, 2, **changes)),
        ("LEC", 5, _payload(70, 3)),
    ]


def _merged(session: Session, entries: list[Any]) -> Any:
    clocks = [session._lap_clock(driver, lap) for driver, lap, _payload in entries]
    return session._merged_telemetry_batch(entries, clocks)


def _assert_same(left: Any, right: Any, lib: str) -> None:
    if lib == "pandas":
        assert type(left) is type(right)
        assert_frame_equal(left, right, check_exact=True, check_column_type=True)
        assert type(left.index) is type(right.index)
        for name in left.columns:
            assert type(left[name].array) is type(right[name].array), name
        return
    assert left.schema == right.schema
    for name in left.columns:
        a, b = left[name], right[name]
        if a.dtype.is_temporal():  # to_list() would drop the nanoseconds
            a, b = a.cast(pl.Int64), b.cast(pl.Int64)
        assert repr(a.to_list()) == repr(b.to_list()), name


CASES: dict[str, dict[str, Any]] = {
    "clean": {},
    "nobody ahead": {
        "driver_ahead": DictionaryChannel(np.array([0], dtype=np.int32), ["None"]),
        "distance_to_driver_ahead": np.array([np.nan]),
    },
    "nulls only ahead": {"driver_ahead": DictionaryChannel(np.array([-1], dtype=np.int32), [])},
    "integer speed": {"speed": np.array([250])},
}


@pytest.mark.parametrize("lib", LIBS)
@pytest.mark.parametrize("case", list(CASES))
@pytest.mark.parametrize("unknown", [(), ("NOR",), ("VER", "NOR", "LEC"), None])
def test_one_pass_build_equals_the_generic_assembly(lib, case, unknown):
    laps = None if unknown is None else _laps(lib, unknown=unknown)
    session = _session(lib, laps)
    entries = _entries(**CASES[case])
    merged = _merged(session, entries)
    assert merged is not None
    if lib == "polars":
        assert type(merged) is pl.DataFrame
    generic = session._assemble_telemetry_batch_generic(entries)
    _assert_same(merged, generic, lib)
    clocked = unknown is not None and len(unknown) < 3
    assert ("SessionTime" in merged.columns) is clocked


@pytest.mark.parametrize("lib", LIBS)
def test_one_lap_and_all_integer_channels(lib):
    session = _session(lib, _laps(lib))
    entries = [("VER", 3, _payload(5, 1, speed=np.arange(5), x=np.arange(5)))]
    _assert_same(_merged(session, entries), session._assemble_telemetry_batch_generic(entries), lib)


@pytest.mark.parametrize("lib", LIBS)
@pytest.mark.parametrize(
    "changes",
    [
        {"speed": [250.0]},  # an orjson list
        {"driver_ahead": ["1"]},
        {"x": None},  # a missing channel
        {"rpm": None},
        {"rpm": np.array([1.0, 2.0])},  # ragged
        {"gear": np.array([7.0])},
        {"brake": np.array([np.nan])},
        {"time": np.array([np.nan])},
        {"time": np.array([np.inf])},
        {"extra": np.array([1.0])},  # an unknown channel
    ],
)
def test_other_payloads_keep_the_generic_assembly(lib, changes):
    session = _session(lib, _laps(lib))
    assert _merged(session, _entries(**changes)) is None


@pytest.mark.parametrize("lib", LIBS)
def test_no_lap_is_declined(lib):
    session = _session(lib, _laps(lib))
    assert _merged(session, []) is None
    assert _merged(session, [("VER", 3, {})]) is None
    assert _merged(session, [("VER", 3, {"dataKey": "x"})]) is None
    assert len(session._assemble_telemetry_batch([])) == 0


@pytest.mark.parametrize("lib", LIBS)
@pytest.mark.parametrize("changes", [{}, {"speed": [250.0]}])
def test_repeated_results_are_equal_and_independent(lib, changes, monkeypatch):
    session = _session(lib, _laps(lib))
    entries = _entries(**changes)
    expected = session._assemble_telemetry_batch_generic(entries)
    first = session._assemble_telemetry_batch(entries)
    for name in ("_merged_telemetry_batch", "_assemble_telemetry_batch_generic"):
        monkeypatch.setattr(session, name, lambda *_a: pytest.fail("the batch was rebuilt"))
    _assert_same(first, expected, lib)
    for _ in range(2):
        if lib == "pandas":
            first.loc[0, "Speed"] = -1.0
            first.loc[0, "Driver"] = "XXX"
            first["Added"] = 1
            del first["RPM"]
        else:
            assert first.session is session
            assert first.driver is None
            first[0, "Speed"] = -1.0
            first.replace_column(0, pl.Series("Spoiled", [0] * first.height))
        first = session._assemble_telemetry_batch(entries)
        _assert_same(first, expected, lib)


@pytest.mark.parametrize("lib", LIBS)
def test_another_batch_payload_or_clock_is_built_anew(lib):
    session = _session(lib)
    entries = _entries()
    assert "SessionTime" not in session._assemble_telemetry_batch(entries).columns
    session._laps = _laps(lib)  # the clock became known
    clocked = session._assemble_telemetry_batch(entries)
    assert "SessionTime" in clocked.columns
    subset = session._assemble_telemetry_batch(entries[1:])
    assert len(subset) == 71
    replaced = [entries[1], ("LEC", 5, _payload(70, 9))]
    _assert_same(
        session._assemble_telemetry_batch(replaced),
        session._assemble_telemetry_batch_generic(replaced),
        lib,
    )
    _assert_same(session._assemble_telemetry_batch(entries), clocked, lib)


@pytest.mark.parametrize("lib", LIBS)
def test_a_failing_build_falls_back(lib, monkeypatch):
    session = _session(lib, _laps(lib))
    entries = _entries()

    def _broken(*_args: Any) -> None:
        raise ValueError("broken")

    monkeypatch.setattr(merged_telemetry, "_lap_channels", _broken)
    _assert_same(
        session._assemble_telemetry_batch(entries),
        session._assemble_telemetry_batch_generic(entries),
        lib,
    )


def _lists(payload: dict[str, Any]) -> dict[str, Any]:
    """The payload as orjson gives it."""
    return {
        name: ["None" if isinstance(x, float) and math.isnan(x) else x for x in values.tolist()]
        if isinstance(values, np.ndarray | DictionaryChannel)
        else values
        for name, values in payload.items()
    }


@pytest.mark.parametrize("case", list(CASES))
@pytest.mark.parametrize("unknown", [(), ("NOR",), None])
def test_polars_list_build_equals_the_generic_assembly(case, unknown):
    laps = None if unknown is None else _laps("polars", unknown=unknown)
    session = _session("polars", laps)
    native = _entries(**CASES[case])
    entries = [(driver, lap, _lists(payload)) for driver, lap, payload in native]
    merged = _merged(session, entries)
    assert merged is not None
    _assert_same(merged, session._assemble_telemetry_batch_generic(entries), "polars")
    _assert_same(merged, _merged(session, native), "polars")


@pytest.mark.parametrize(
    "changes",
    [
        {"distance_to_driver_ahead": [None]},
        {"time": [0]},
        {"speed": [250]},
        {"driver_ahead": [None]},
    ],
)
def test_polars_lists_of_one_type_per_lap(changes):
    session = _session("polars", _laps("polars"))
    entries = [
        (driver, lap, {**_lists(payload), **(changes if driver == "NOR" else {})})
        for driver, lap, payload in _entries()
    ]
    merged = _merged(session, entries)
    assert merged is not None
    _assert_same(merged, session._assemble_telemetry_batch_generic(entries), "polars")


@pytest.mark.parametrize(
    "changes",
    [
        {"gear": [7.5]},
        {"speed": ["fast"]},
        {"speed": [True]},
        {"time": ["None"]},
        {"time": [float("nan")]},
        {"extra": [1.0]},
        {"x": np.array([1.0])},  # lists and arrays mixed
    ],
)
def test_polars_lists_that_are_not_clean_are_declined(changes):
    session = _session("polars", _laps("polars"))
    entries = [
        (driver, lap, {**_lists(payload), **(changes if driver == "NOR" else {})})
        for driver, lap, payload in _entries()
    ]
    assert _merged(session, entries) is None


SELECTION = {
    "Driver": ["VER", "VER", "NOR", "NOR", "LEC", "LEC", "HAM", "SAI"],
    "LapNumber": [1.0, 2.0, 1.0, 2.0, 1.0, 2.0, 1.0, 1.0],
    "seconds": [81.0, 80.0, 80.0, 80.0, 79.0, 82.0, None, 78.0],
    "Deleted": [False, False, None, False, True, False, False, True],
}


def _selection_laps(lib: str, *, category: bool, deleted: bool, numbers: list[Any]) -> Any:
    columns = ["Driver", "LapNumber", "LapTime", *(["Deleted"] if deleted else [])]
    if lib == "polars":
        ns = [None if s is None else int(s * 1e9) for s in SELECTION["seconds"]]
        frame = pl.DataFrame(
            {
                "Driver": pl.Series(
                    SELECTION["Driver"], dtype=pl.Categorical if category else pl.String
                ),
                "LapNumber": pl.Series(numbers, dtype=pl.Float64),
                "LapTime": pl.Series(ns, dtype=pl.Int64).cast(pl.Duration("ns")),
                "Deleted": pl.Series(SELECTION["Deleted"], dtype=pl.Boolean),
            }
        )
        return frame.select(columns)
    laps = pd.DataFrame(
        {
            "Driver": pd.Series(SELECTION["Driver"], dtype="category" if category else object),
            "LapNumber": numbers,
            "LapTime": pd.to_timedelta(pd.Series(SELECTION["seconds"]), unit="s"),
            "Deleted": pd.array(SELECTION["Deleted"], dtype="boolean"),
        }
    )
    return laps[columns]


@pytest.mark.parametrize("lib", LIBS)
@pytest.mark.parametrize("category", [False, True])
@pytest.mark.parametrize("deleted", [False, True])
@pytest.mark.parametrize("by_driver", [False, True])
@pytest.mark.parametrize("drivers", [None, ["NOR", "VER"], ["LEC"], ["HAM"], ["XXX"]])
def test_refs_are_the_rows_of_get_fastest_laps(lib, category, deleted, by_driver, drivers):
    laps = _selection_laps(lib, category=category, deleted=deleted, numbers=SELECTION["LapNumber"])
    session = _session(lib, laps)
    frame = session.get_fastest_laps(by_driver=by_driver, drivers=drivers)
    refs = session._fastest_refs_from_loaded_laps(by_driver=by_driver, drivers=drivers)
    if len(frame) == 0:
        assert refs is None
        return
    rows = zip(list(frame["Driver"]), list(frame["LapNumber"]), strict=True)
    assert refs == [(driver, int(lap)) for driver, lap in rows]


@pytest.mark.parametrize("lib", LIBS)
def test_refs_leave_odd_tables_to_get_fastest_laps(lib):
    session = _session(lib)
    assert session._fastest_refs_from_loaded_laps(by_driver=True, drivers=None) is None
    nameless = _selection_laps(lib, category=False, deleted=True, numbers=[None] * 8)
    laps = _selection_laps(lib, category=False, deleted=True, numbers=SELECTION["LapNumber"])
    seconds: Any = SELECTION["seconds"]
    floats = (
        laps.with_columns(pl.Series("LapTime", seconds))
        if lib == "polars"
        else laps.assign(LapTime=seconds)
    )
    for table in (nameless, floats, laps[["Driver", "LapNumber"]], laps[:0]):
        session._laps = table
        assert session._fastest_refs_from_loaded_laps(by_driver=True, drivers=None) is None
    if lib == "pandas":
        session._laps = pd.concat([laps, laps["LapTime"]], axis=1)
        assert session._fastest_refs_from_loaded_laps(by_driver=True, drivers=None) is None


def test_changed_laps_change_the_answer():
    laps = _selection_laps("pandas", category=False, deleted=True, numbers=SELECTION["LapNumber"])
    session = _session("pandas", laps)
    refs = session._fastest_refs_from_loaded_laps(by_driver=True, drivers=None)
    assert refs == [("VER", 2), ("NOR", 1), ("LEC", 2)]
    laps.loc[1, "Deleted"] = True
    refs = session._fastest_refs_from_loaded_laps(by_driver=True, drivers=None)
    assert refs == [("NOR", 1), ("VER", 1), ("LEC", 2)]


_NUMPY_FREE = """
import sys

import polars as pl

from tif1.cache import get_cache
from tif1.core import Session

payload = {
    "time": [0.0, 0.25, 0.5], "rpm": [10000.0, 10001.5, 10002.0], "speed": [200, 201, 202],
    "gear": [7, 7, 8], "throttle": [99.5, 100, 100], "brake": [0, 0, 1], "drs": [0, 8, 12],
    "distance": [0.0, 1.5, 3.0], "rel_distance": [0.0, 0.5, 1.0], "x": [1.0, 2.0, 3.0],
    "y": [1.0, 2.0, 3.0], "z": [1.0, 2.0, 3.0], "driver_ahead": ["4", "None", "4"],
    "distance_to_driver_ahead": [1.5, "None", 2.5], "acc_x": [0.0, 0.1, 0.2],
    "acc_y": [0.0, 0.1, 0.2], "acc_z": [0.0, 0.1, 0.2],
}
session = Session(2025, "Bahrain Grand Prix", "Race", enable_cache=True, lib="polars")
session._memo.has_session_data = True
second = 1_000_000_000
session._laps = pl.DataFrame({
    "Driver": ["VER", "NOR"],
    "LapNumber": [2.0, 3.0],
    "LapTime": pl.Series([81 * second, 80 * second]).cast(pl.Duration("ns")),
    "LapStartTime": pl.Series([3600 * second, 3700 * second]).cast(pl.Duration("ns")),
    "LapStartDate": pl.Series([10**18, 10**18 + second]).cast(pl.Datetime("ns")),
})
for driver, lap in (("VER", 2), ("NOR", 3)):
    get_cache().set_telemetry(session.year, session.gp, session.session, driver, lap, payload)
for _ in range(2):
    tel = session.get_fastest_laps_tels()
    assert tel["Driver"].to_list() == ["NOR"] * 3 + ["VER"] * 3
    clock = tel["SessionTime"].cast(pl.Int64).to_list()
    assert clock[:2] == [3700 * second, 3700 * second + second // 4]
    assert tel["DistanceToDriverAhead"].to_list() == [1.5, None, 2.5] * 2
print([name for name in ("numpy", "pandas", "pyarrow") if name in sys.modules])
"""


def test_first_polars_batch_does_not_import_numpy(tmp_path):
    env = {
        **os.environ,
        "TIF1_CACHE_DIR": str(tmp_path / "cache"),
        "TIF1_OFFLINE_MODE": "true",
        "HOME": str(tmp_path),
        "PYTHONPATH": str(Path(tif1.__file__).parents[1]),
    }
    done = subprocess.run(
        [sys.executable, "-c", _NUMPY_FREE],
        capture_output=True,
        text=True,
        encoding="utf-8",
        env=env,
        check=False,
        timeout=60,
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip().splitlines()[-1] == "[]"

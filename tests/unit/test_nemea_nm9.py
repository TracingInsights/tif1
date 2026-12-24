"""Nemea NM9: the pandas driver/team selections and ``pick_fastest`` give pandas' own answers.

One run of rows is a slice instead of a boolean take, the driver and team
masks come from the category codes, ``pick_fastest`` reads its two columns as
stored, and the interleaved row dtype is remembered across fresh selections.
The references are the public pandas expressions the fast paths replace.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
import pytest

from tif1 import models
from tif1.models import Lap, Laps

NUMBERS = {"VER": "1", "NOR": "4", "LEC": "16", "HAM": "44"}
TEAMS = {"VER": "Red Bull", "NOR": "McLaren", "LEC": "Ferrari", "HAM": "Ferrari"}


def _laps(drivers: list[str]) -> Laps:
    n = len(drivers)
    seconds = 90.0 + (np.arange(n) * 7) % 5
    frame = pd.DataFrame(
        {
            "Time": pd.to_timedelta(np.arange(n) * 90.0, unit="s"),
            "Driver": pd.Categorical(drivers, categories=[*NUMBERS, "OLD"]),
            "DriverNumber": pd.Series([NUMBERS[d] for d in drivers], dtype=object),
            "Team": pd.Categorical([TEAMS[d] for d in drivers]),
            "LapTime": pd.to_timedelta(seconds, unit="s"),
            "LapNumber": np.arange(n, dtype="float64") + 1,
            "IsPersonalBest": np.arange(n) % 3 != 1,
            "FastF1Generated": pd.array([False] * n, dtype="boolean"),
            "Position": pd.array(list(range(n)), dtype="Int64"),
            "Compound": pd.array(["SOFT"] * n, dtype="str"),
        }
    )
    if n > 1:
        frame.loc[1, "LapTime"] = pd.NaT
    return Laps(frame, session=object())


RUNS = ["VER"] * 3 + ["LEC"] * 2 + ["HAM"] + ["NOR"] * 4
MIXED = ["VER", "NOR", "VER", "LEC", "NOR", "HAM", "VER"]


def _variants() -> dict[str, Laps]:
    runs = _laps(RUNS)
    ints = runs.copy()
    ints["DriverNumber"] = pd.Series([int(v) for v in runs["DriverNumber"]], dtype=object)
    holes = runs.copy()
    holes["DriverNumber"] = pd.Series([pd.NA, *runs["DriverNumber"][1:]], dtype=object)
    holes["Driver"] = holes["Driver"].where(np.arange(len(holes)) != 4)
    text = runs.copy()
    text["Driver"] = text["Driver"].astype("str")
    text["Team"] = text["Team"].astype(object)
    named = runs.copy()
    named.index.name = "row"
    return {
        "runs": runs,
        "mixed": _laps(MIXED),
        "one driver": _laps(["VER"] * 3),
        "empty": runs.iloc[:0],
        "one row": runs.iloc[3:4],
        "tail": runs.iloc[2:],
        "step": runs.iloc[::2],
        "reversed": runs.iloc[::-1],
        "filtered": runs[runs["LapNumber"] != 2],
        "stacked": Laps(pd.concat([runs, runs]), session=runs.session),
        "str labels": runs.set_axis([f"r{i}" for i in range(len(runs))]),
        "dates": runs.set_axis(pd.date_range("2025-01-01", periods=len(runs))),
        "named": named,
        "text": text,
        "int objects": ints,
        "Int64": runs.assign(
            DriverNumber=pd.array([int(v) for v in runs["DriverNumber"]], "Int64")
        ),
        "holes": holes,
    }


def _same(got: pd.DataFrame, want: pd.DataFrame) -> None:
    assert type(got) is type(want) is Laps
    assert got.session is want.session
    assert type(got.index) is type(want.index)
    if isinstance(want.index, pd.RangeIndex):
        assert str(got.index) == str(want.index)  # start, stop, step and name
    # A copied run is consolidated, a boolean take of a frame with loose columns is not.
    layouts = [[b.dtype for b in frame._mgr.consolidate().blocks] for frame in (got, want)]
    assert layouts[0] == layouts[1]
    pd.testing.assert_frame_equal(got, want, check_exact=True)


def _number_reference(laps: Laps, numbers: list[str]) -> np.ndarray:
    column = laps["DriverNumber"]
    if pd.api.types.is_numeric_dtype(column):
        column = column.astype("Int64").astype("string")
    elif not column.isin(numbers).any():
        column = column.astype("string")
    return column.isin(numbers).fillna(False).to_numpy(dtype=bool)


@pytest.mark.parametrize("name", list(_variants()))
def test_selections_match_the_pandas_expressions(name: str) -> None:
    laps = _variants()[name]
    for codes in (["VER"], ["LEC"], ["OLD"], ["XXX"], ["LEC", "HAM"], ["VER", "NOR"], []):
        want = laps[laps["Driver"].isin(codes).to_numpy(dtype=bool)]
        _same(laps.pick_drivers(codes), want)
        if len(codes) == 1:
            _same(laps.pick_drivers(codes[0].lower()), want)
            _same(laps.pick_driver(codes[0]), laps[laps["Driver"] == codes[0]])
    for numbers in (["1"], ["44"], ["99"], ["16", "44"], ["1", "4"]):
        want = laps[_number_reference(laps, numbers)]
        _same(laps.pick_drivers(numbers), want)
        if len(numbers) == 1:
            _same(laps.pick_drivers(int(numbers[0])), want)
            _same(laps.pick_driver(numbers[0]), want)
    both = laps["Driver"].isin(["VER"]).to_numpy(dtype=bool) | _number_reference(laps, ["16"])
    _same(laps.pick_drivers(["VER", 16]), laps[both])
    for team in ("Ferrari", "McLaren", "ferrari", "Nobody"):
        want = laps[laps["Team"] == team]
        _same(laps.pick_team(team), want)
        _same(laps.pick_teams(team), want)


def _fastest_reference(laps: Laps, only_by_time: bool) -> pd.Series | None:
    usable = laps["LapTime"].notna().to_numpy()
    if not only_by_time:
        usable = usable & laps["IsPersonalBest"].eq(True).fillna(False).to_numpy(dtype=bool)
    if not usable.any():
        return None
    times = laps["LapTime"].to_numpy().astype("m8[ns]").view("i8")
    rows = np.flatnonzero(usable)
    return pd.DataFrame(laps).iloc[int(rows[np.argmin(times[rows])])]


@pytest.mark.parametrize("only_by_time", [False, True])
@pytest.mark.parametrize("retype", ["ns", "ms", "nullable flags", "object flags", "no times"])
def test_pick_fastest_matches_the_pandas_expressions(retype: str, only_by_time: bool) -> None:
    for frame in _variants().values():
        laps = frame.copy()
        if retype == "ms":
            laps["LapTime"] = laps["LapTime"].astype("m8[ms]")
        elif retype == "nullable flags":
            laps["IsPersonalBest"] = laps["IsPersonalBest"].astype("boolean")
            laps.iloc[:1, laps.columns.get_loc("IsPersonalBest")] = pd.NA
        elif retype == "object flags":
            laps["IsPersonalBest"] = laps["IsPersonalBest"].astype(object)
            laps.iloc[:1, laps.columns.get_loc("IsPersonalBest")] = None
        elif retype == "no times":
            laps["LapTime"] = pd.Series(pd.NaT, index=laps.index, dtype="m8[ns]")
        got: Any = laps.pick_fastest(only_by_time=only_by_time)
        want = _fastest_reference(laps, only_by_time)
        if want is None:
            assert got is None
            continue
        assert type(got) is Lap
        assert got.session is laps.session
        assert [type(v) for v in got] == [type(v) for v in want]
        pd.testing.assert_series_equal(pd.Series(got), want, check_exact=True)


def test_writes_to_a_run_do_not_cross() -> None:
    laps = _laps(RUNS)
    picked = laps.pick_drivers("LEC")
    picked.loc[picked.index[0], "LapNumber"] = 99.0
    assert laps["LapNumber"].iloc[3] == 4.0
    laps.loc[4, "LapNumber"] = 77.0
    assert picked["LapNumber"].tolist() == [99.0, 5.0]


@pytest.mark.parametrize(
    "pick",
    [
        lambda laps: laps.pick_drivers("LEC"),
        lambda laps: laps.pick_drivers("16"),
        lambda laps: laps.pick_driver("LEC"),
        lambda laps: laps.pick_driver("16"),
        lambda laps: laps.pick_team("Ferrari"),
        lambda laps: laps.pick_teams("Ferrari"),
    ],
)
def test_arrays_of_a_run_are_not_the_arrays_of_the_table(pick) -> None:
    """Copy-on-write leaves masked and category arrays writable, so a run is copied."""
    laps = _laps(RUNS)
    laps["Wind"] = pd.array(range(len(laps)), dtype="Int64")
    laps["Flag"] = pd.array([True] * len(laps), dtype="boolean")
    laps["Tyre"] = pd.Categorical(["SOFT", "HARD"] * (len(laps) // 2) + ["SOFT"] * (len(laps) % 2))
    before = laps.copy()
    picked = pick(laps)
    assert len(picked)
    for name in laps.columns:
        mine, table = picked[name].array, laps[name].array
        for part in ("_data", "_mask", "_codes", "_ndarray"):
            if isinstance(getattr(mine, part, None), np.ndarray):
                assert not np.shares_memory(getattr(mine, part), getattr(table, part)), name
    picked["Wind"].to_numpy()[:] = -1
    picked["Flag"].to_numpy()[:] = False
    pd.testing.assert_frame_equal(laps, before)


def test_a_changed_table_gives_the_new_answer() -> None:
    laps = _laps(RUNS)
    assert len(laps.pick_drivers("LEC")) == len(laps.pick_drivers("16")) == 2
    laps.loc[5, "Driver"] = "LEC"
    laps.loc[5, "DriverNumber"] = "16"
    assert laps.pick_drivers("LEC").index.tolist() == [3, 4, 5]
    assert laps.pick_drivers("16").index.tolist() == [3, 4, 5]
    assert laps.pick_drivers("HAM").empty
    laps.loc[5, "LapTime"] = pd.Timedelta(seconds=1)
    laps.loc[5, "IsPersonalBest"] = True
    assert laps.pick_drivers("LEC").pick_fastest()["LapNumber"] == 6.0


@pytest.mark.parametrize(
    ("column", "call"),
    [
        ("Driver", lambda laps: laps.pick_drivers("VER")),
        ("Driver", lambda laps: laps.pick_drivers("1")),
        ("Team", lambda laps: laps.pick_team("Ferrari")),
        ("Team", lambda laps: laps.pick_teams("Ferrari")),
    ],
)
def test_a_missing_column_still_raises(column: str, call: Any) -> None:
    with pytest.raises(KeyError, match=column):
        call(_laps(RUNS).drop(columns=column))


def test_no_driver_number_column_matches_nothing() -> None:
    assert _laps(RUNS).drop(columns="DriverNumber").pick_drivers("1").empty


def test_a_duplicated_column_is_left_to_pandas() -> None:
    laps = _laps(RUNS)
    twice = Laps(pd.concat([laps, laps[["Driver"]]], axis=1), session=laps.session)
    want = twice[twice["Driver"].isin(["VER"]).to_numpy(dtype=bool)]
    _same(twice.pick_drivers("VER"), want)


def test_row_dtype_is_remembered_across_fresh_frames(monkeypatch: pytest.MonkeyPatch) -> None:
    laps = _laps(RUNS)
    calls: list[int] = []
    real = models._interleaved_dtype
    monkeypatch.setattr(models, "_ROW_DTYPE_CACHE", {})
    monkeypatch.setattr(
        models, "_interleaved_dtype", lambda dtypes: calls.append(1) or real(dtypes)
    )
    frames = [laps.iloc[i : i + 3] for i in range(5)]
    assert all(type(frame.iloc[0]) is Lap for frame in frames)
    assert len(calls) == 1
    # another extension dtype in the same place is another key
    boolean, text = pd.BooleanDtype(), pd.StringDtype()
    assert models._row_interleaved_dtype((boolean, boolean)) == boolean
    assert models._row_interleaved_dtype((boolean, text)) == np.dtype("O")
    assert models._row_interleaved_dtype((boolean, np.dtype("bool"))) == boolean

"""Mycenae M6: the column-by-column Ergast flatten and the typed frame build.

``structure._flatten_by_element`` and pandas' own inference define the answers;
the fast routes must give the same ones on real payloads and on damaged ones.
"""

from __future__ import annotations

import contextlib
import copy
import datetime
import json
from pathlib import Path
from typing import Any, ClassVar

import pandas as pd
import pytest

from tif1.ergast import frames, structure
from tif1.ergast.interface import ErgastResultFrame

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "ergast"
CHINA = "stats/2025/chinese-grand-prix"
SILVERSTONE = "stats/1950/british-grand-prix"


def _table(name: str, *path: str) -> list:
    value: Any = json.loads((FIXTURES / name).read_text(encoding="utf-8"))["MRData"]
    for key in path:
        value = value[key]
        if isinstance(value, list) and key != path[-1]:
            value = value[0]
    return value


TABLES: dict[str, tuple[tuple[str, ...], dict]] = {
    "results_2025": (
        (f"{CHINA}/results.json", "RaceTable", "Races", "Results"),
        structure.RaceResults,
    ),
    "results_1950": (
        (f"{SILVERSTONE}/results.json", "RaceTable", "Races", "Results"),
        structure.RaceResults,
    ),
    "sprint": (
        (f"{CHINA}/sprint_results.json", "RaceTable", "Races", "SprintResults"),
        structure.SprintResults,
    ),
    "qualifying": (
        (f"{CHINA}/quali_results.json", "RaceTable", "Races", "QualifyingResults"),
        structure.QualifyingResults,
    ),
    "laps": ((f"{CHINA}/laptimes.json", "RaceTable", "Races", "Laps"), structure.Laps),
    "pitstops": (
        (f"{CHINA}/pitstops.json", "RaceTable", "Races", "PitStops"),
        structure.PitStops,
    ),
    "driver_standings": (
        (f"{CHINA}/driverPoints.json", "StandingsTable", "StandingsLists", "DriverStandings"),
        structure.DriverStandings,
    ),
    "constructor_standings": (
        (f"{CHINA}/teamPoints.json", "StandingsTable", "StandingsLists", "ConstructorStandings"),
        structure.ConstructorStandings,
    ),
    "schedule_2025": (
        ("stats/2025/events.json", "RaceTable", "Races"),
        structure.Races_Schedule,
    ),
    "schedule_1950": (
        ("stats/1950/events.json", "RaceTable", "Races"),
        structure.Races_Schedule,
    ),
    "circuits": (
        ("jolpica/circuits_2024.json", "CircuitTable", "Circuits"),
        structure.Circuits,
    ),
    "drivers": (("jolpica/drivers_2024.json", "DriverTable", "Drivers"), structure.Drivers),
    "seasons": (("jolpica/seasons_limit5.json", "SeasonTable", "Seasons"), structure.Seasons),
    "status": (("jolpica/status_2024.json", "StatusTable", "Status"), structure.Status),
}


def _cells(columns: dict[str, list]) -> list:
    """Order, names, Python types and values (``repr`` tells NaN from None)."""
    return [(name, [(type(v), repr(v)) for v in values]) for name, values in columns.items()]


def _damage(rows: list, how: str) -> list:
    rows = copy.deepcopy(rows)
    for index, row in enumerate(rows):
        if how == "row_keys_missing" and index % 2 == 0:
            for key in list(row)[::2]:
                del row[key]
        elif how == "none_values" and index % 3 == 1:
            for key in list(row):
                if not isinstance(row[key], (dict, list)):
                    row[key] = None
        elif how in ("block_keys_missing", "unhashable_values", "blank_values"):
            for block in row.values():
                for item in block if isinstance(block, list) else [block]:
                    if not isinstance(item, dict):
                        continue
                    for key in list(item)[index % 3 :: 3]:
                        if how == "block_keys_missing":
                            del item[key]
                        else:
                            item[key] = [] if how == "unhashable_values" else ""
    return rows


@pytest.mark.parametrize("name", TABLES)
class TestSameAnswers:
    def test_real_rows_take_the_column_route(self, name, monkeypatch):
        path, category = TABLES[name]
        rows = _table(*path)
        expected = _cells(structure._flatten_by_element(rows, category, True))

        def _unexpected(*_args: Any) -> None:
            raise AssertionError("the element route ran")

        monkeypatch.setattr(structure, "_flatten_by_element", _unexpected)
        before = json.dumps(rows)
        assert _cells(structure.flatten_rows(rows, category)) == expected
        assert _cells(structure.flatten_rows(rows[:1], category))
        assert json.dumps(rows) == before

    @pytest.mark.parametrize(
        "how",
        [
            "row_keys_missing",
            "block_keys_missing",
            "none_values",
            "blank_values",
            "unhashable_values",
        ],
    )
    def test_damaged_rows(self, name, how):
        path, category = TABLES[name]
        rows = _damage(_table(*path), how)
        expected = _cells(structure._flatten_by_element(rows, category, True))
        assert _cells(structure.flatten_rows(rows, category)) == expected

    def test_uncast_and_empty(self, name):
        path, category = TABLES[name]
        rows = _table(*path)
        expected = _cells(structure._flatten_by_element(rows, category, False))
        assert _cells(structure.flatten_rows(rows, category, cast=False)) == expected
        assert structure.flatten_rows([], category) == {}

    def test_frame_equals_pandas_inference(self, name):
        path, category = TABLES[name]
        rows = _table(*path)
        for data in (rows, rows[:1], _damage(rows, "block_keys_missing")):
            columns = structure._flatten_by_element(data, category, True)
            if len(set(map(len, columns.values()))) > 1:  # damaged laps: both raise
                with pytest.raises(ValueError, match="same length"):
                    ErgastResultFrame(response=data, category=category)
                continue
            expected = pd.DataFrame(columns)
            frame = ErgastResultFrame(response=data, category=category)
            pd.testing.assert_frame_equal(pd.DataFrame(frame), expected, check_exact=True)
            assert [str(t) for t in frame.dtypes] == [str(t) for t in expected.dtypes]
            assert frame.columns.dtype == expected.columns.dtype
            assert type(frame.index) is type(expected.index)
            assert type(frame) is ErgastResultFrame


class TestFlattenEdges:
    def test_first_seen_order_with_a_partial_time_block(self):
        rows = [
            {"number": "1", "Time": {"millis": "5400000"}},
            {"number": "2", "position": "2", "Time": {"time": "+1.500"}},
            {"number": "3", "Time": {"millis": "", "time": "1:30:01.500"}},
        ]
        columns = structure.flatten_rows(rows, structure.RaceResults)
        reference = structure._flatten_by_element(rows, structure.RaceResults, True)
        assert _cells(columns) == _cells(reference)
        assert list(columns)[:2] == ["number", "totalRaceTimeMillis"]

    def test_a_column_two_blocks_write(self):
        speed = {"units": "kph", "speed": "206.018"}
        rows = [
            {"FastestLap": {"rank": "1", "AverageSpeed": speed}},
            {"AverageSpeed": {"units": "mph", "speed": "1.0"}},
        ]
        columns = structure.flatten_rows(rows, structure.RaceResults)
        assert _cells(columns) == _cells(
            structure._flatten_by_element(rows, structure.RaceResults, True)
        )

    @pytest.mark.parametrize("bad", [None, "text", 7])
    def test_a_block_of_the_wrong_type_raises_as_before(self, bad):
        rows = [{"number": "1", "Driver": bad}]
        try:
            expected = _cells(structure._flatten_by_element(rows, structure.RaceResults, True))
        except TypeError as exc:
            with pytest.raises(type(exc)):
                structure.flatten_rows(rows, structure.RaceResults)
        else:
            assert _cells(structure.flatten_rows(rows, structure.RaceResults)) == expected

    @pytest.mark.parametrize(
        "laps",
        [
            [{"number": "1", "Timings": []}],
            [{"number": "1"}],
            [{"Timings": [{"driverId": "a", "position": "1", "time": "1:30.000"}]}],
            [
                {"number": "1", "Timings": [{"driverId": "a", "time": "1:30.000"}]},
                {"number": "2", "Timings": [{"driverId": "a", "position": "1"}]},
            ],
        ],
    )
    def test_incomplete_laps(self, laps):
        columns = structure.flatten_rows(laps, structure.Laps)
        assert _cells(columns) == _cells(structure._flatten_by_element(laps, structure.Laps, True))

    def test_memo_is_bounded(self):
        memo = structure._CastMemo(structure.save_int)
        for value in range(memo._MAX_ENTRIES + 10):
            assert memo[str(value)] == value
        assert len(memo) <= memo._MAX_ENTRIES

    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            ("1:37.284", datetime.timedelta(minutes=1, seconds=37, milliseconds=284)),
            ("+9.748", datetime.timedelta(seconds=9, milliseconds=748)),
            ("+1:02.003", datetime.timedelta(minutes=1, seconds=2, milliseconds=3)),
            ("59.999", datetime.timedelta(seconds=59, milliseconds=999)),
            ("60.000", None),
            ("61:00.000", None),
            ("-1.500", datetime.timedelta(seconds=-1, milliseconds=-500)),
            ("1.5", datetime.timedelta(seconds=1, milliseconds=500)),
            ("1:30:01.500", datetime.timedelta(hours=1, minutes=30, milliseconds=1500)),
            ("+1 Lap", datetime.timedelta(seconds=1)),
        ],
    )
    def test_clock_short_cut(self, text, expected):
        assert structure.timedelta_from_ergast(text) == expected


class TestFramesAreIndependent:
    def test_two_frames_of_one_response(self):
        path, category = TABLES["results_2025"]
        rows = _table(*path)
        first = ErgastResultFrame(response=rows, category=category)
        second = ErgastResultFrame(response=rows, category=category)
        reference = second.copy(deep=True)
        first.loc[0, "position"] = 99
        first.loc[0, "driverId"] = "nobody"
        first.loc[0, "totalRaceTime"] = pd.Timedelta(0)
        first.columns.name = "renamed"
        first.index.name = "row"
        pd.testing.assert_frame_equal(second, reference)
        assert second.columns.name is None
        assert second.index.name is None


class TestTypedFrameEdges:
    CATEGORY = structure.PitStops

    def _same(self, rows: list, category: dict, **kwargs: Any) -> None:
        columns = structure._flatten_by_element(rows, category, True)
        expected = pd.DataFrame(columns, **kwargs)
        frame = ErgastResultFrame(response=rows, category=category, **kwargs)
        pd.testing.assert_frame_equal(pd.DataFrame(frame), expected, check_exact=True)
        for name in expected:
            got, want = frame[name].tolist(), expected[name].tolist()
            assert [(type(v), repr(v)) for v in got] == [(type(v), repr(v)) for v in want]

    def test_constructor_keywords_still_act_on_the_lists(self):
        rows = [{"driverId": "a", "lap": "1"}, {"driverId": "b", "lap": "2"}]
        self._same(rows, self.CATEGORY, index=["x", "y"])
        self._same(rows, self.CATEGORY, columns=["lap", "other"])

    def test_missing_cells_of_every_kind(self):
        full = {"driverId": "a", "stop": "1", "time": "17:00:01", "duration": "21.500"}
        self._same([full, {"lap": "3"}], self.CATEGORY)
        self._same([{"lap": "3"}, full, {"duration": "", "time": "x"}], self.CATEGORY)
        self._same([{"duration": None, "time": None}], self.CATEGORY)
        self._same([{"duration": None}, {"lap": "1"}], self.CATEGORY)

    def test_dates_and_long_integers(self):
        rows = [{"dateOfBirth": "1990-01-02", "permanentNumber": str(2**60 + 1)}, {"code": "ABC"}]
        self._same(rows, structure.Drivers)
        self._same([{"permanentNumber": str(2**70)}], structure.Drivers)
        self._same([{"dateOfBirth": "never"}, {"dateOfBirth": "1990-01-02"}], structure.Drivers)

    def test_mixed_cells_keep_pandas_answer(self):
        from tif1.ergast.frames import _typed_columns

        day, gap = datetime.datetime(2024, 5, 1), datetime.timedelta(seconds=1)  # noqa: DTZ001
        aware = datetime.datetime(2024, 5, 1, tzinfo=datetime.UTC)
        nan = float("nan")
        columns = {
            "gap_and_number": [gap, 1.5, nan],
            "day_and_gap": [day, gap, None],
            "aware": [aware, aware, nan],
            "text_and_number": ["a", 1.5, nan],
            "text": ["a", nan, "b"],
            "bools": [True, False, True],
            "nothing": [None, None, None],
            "lists": [["a"], ["a", "b"], nan],
            "infinite": [1, float("inf"), nan],
        }
        frame = pd.DataFrame(_typed_columns(columns))
        pd.testing.assert_frame_equal(frame, pd.DataFrame(columns), check_exact=True)

    def test_unequal_laps_still_raise(self):
        laps = [{"number": "1", "Timings": [{"driverId": "a"}, {"driverId": "b", "position": "2"}]}]
        with pytest.raises(ValueError, match="same length"):
            ErgastResultFrame(response=laps, category=structure.Laps)


class TestTypedColumns:
    """pandas would answer the same from plain lists: check that the arrays are built."""

    COLUMNS: ClassVar[dict[str, list]] = {
        "text": ["a", "b", "c"],
        "text_with_gap": ["a", float("nan"), "c"],
        "whole": [1, 2, 3],
        "whole_with_gap": [1, float("nan"), 3],
        "real": [1.5, 2.5, float("nan")],
        "duration": [datetime.timedelta(seconds=1), None, float("nan")],
        "date": [datetime.datetime(2025, 3, 1), None, datetime.datetime(2025, 3, 2)],  # noqa: DTZ001
        "clock": [datetime.time(5), None, datetime.time(6)],
    }

    def test_every_clean_kind_is_typed(self):
        typed = frames._typed_columns(self.COLUMNS)
        assert [name for name, array in typed.items() if isinstance(array, list)] == []

    @pytest.mark.parametrize("option", [("mode.string_storage", "python"), None])
    def test_the_frame_equals_pandas_inference(self, option):
        with pd.option_context(*option) if option else contextlib.nullcontext():
            typed = pd.DataFrame(frames._typed_columns(self.COLUMNS))
            pd.testing.assert_frame_equal(typed, pd.DataFrame(self.COLUMNS), check_exact=True)

    @pytest.mark.parametrize("name", sorted(TABLES))
    def test_real_tables_take_the_typed_route(self, name):
        path, category = TABLES[name]
        typed = frames._typed_columns(structure.flatten_rows(_table(*path), category))
        assert any(not isinstance(array, list) for array in typed.values())

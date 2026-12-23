"""Mycenae M10: a lap of ``PolarsLaps.iterlaps()`` slices its one-row frame on first use.

The laps are compared with the public constructor over ``laps.slice(i, 1)``,
which is what ``iterlaps`` built for every lap before.
"""

from __future__ import annotations

import copy
import pickle
from typing import Any

import pytest

pl = pytest.importorskip("polars")
from polars.testing import assert_frame_equal  # noqa: E402

from tif1.models_polars import PolarsLap, PolarsLaps, PolarsTelemetry  # noqa: E402

from .test_polars_session_wiring import _Cdn  # noqa: E402


class _Session:
    """The session seam ``PolarsLap.telemetry`` reads."""

    def __init__(self) -> None:
        self.asked: list[tuple[str, int]] = []

    def _resolve_telemetry_ultra_cold_mode(self, _mode: Any) -> bool:
        return False

    def _get_telemetry_df_for_ref(self, driver: str, lap: int, **_: Any) -> pl.DataFrame:
        self.asked.append((driver, lap))
        return pl.DataFrame({"Speed": [float(lap)]})


def _table(rows: int = 6) -> pl.DataFrame:
    """Race-like laps: ns clocks with a gap, a NaN, null texts, a sub-microsecond time."""
    second = 1_000_000_000
    times = [None if i == 2 else 90 * second + i * 1_500 for i in range(rows)]
    return pl.DataFrame(
        {
            "Driver": pl.Series(["VER", "VER", "LEC", "LEC", "HAM", "HAM"][:rows], dtype=pl.String),
            "LapNumber": pl.Series([1, 2, 1, 2, 1, 2][:rows], dtype=pl.Int64),
            "LapTime": pl.Series(times, dtype=pl.Int64).cast(pl.Duration("ns")),
            "LapStartDate": pl.Series(
                [(1_744_556_400 + 90 * i) * second for i in range(rows)], dtype=pl.Int64
            ).cast(pl.Datetime("ns")),
            "TyreLife": pl.Series(
                [1.0, float("nan"), None, 4.0, 5.0, 6.0][:rows], dtype=pl.Float64
            ),
            "Compound": pl.Series(
                [None, "SOFT", "HARD", None, "SOFT", "SOFT"][:rows], dtype=pl.String
            ),
            "Deleted": pl.Series([False, None, True, False, False, False][:rows], dtype=pl.Boolean),
        }
    )


def _laps(session: Any = None, rows: int = 6) -> PolarsLaps:
    return PolarsLaps._from_frame(_table(rows), session)


@pytest.fixture
def slices(monkeypatch) -> list[int]:
    """The offset of every ``PolarsLaps.slice`` call."""
    seen: list[int] = []
    real = PolarsLaps.slice

    def spy(self, offset, length=None):
        seen.append(offset)
        return real(self, offset, length)

    monkeypatch.setattr(PolarsLaps, "slice", spy)
    return seen


def _assert_same_lap(lap: PolarsLap, expected: PolarsLap) -> None:
    assert type(lap) is PolarsLap
    assert repr(lap) == repr(expected)  # names, order and values (NaN included)
    assert [type(value) for value in lap.values()] == [type(value) for value in expected.values()]
    assert list(lap) == list(expected)
    assert len(lap) == len(expected)
    assert lap.session is expected.session
    assert lap.name == expected.name
    assert (lap.driver, lap.lap_number) == (expected.driver, expected.lap_number)
    assert type(lap.frame) is type(expected.frame) is PolarsLaps
    assert lap.frame.schema == expected.frame.schema
    assert lap.frame.session is expected.frame.session
    assert lap.frame._detached == expected.frame._detached
    assert_frame_equal(lap.frame, expected.frame)


@pytest.mark.parametrize("rows", [0, 1, 6])
@pytest.mark.parametrize("require", [None, ["LapTime"], ["TyreLife", "Compound"]])
def test_laps_equal_the_public_constructor(rows, require):
    session = _Session()
    laps = _laps(session, rows)
    keep = [
        i
        for i, row in enumerate(laps.rows(named=True))
        if all(row[c] is not None and row[c] == row[c] for c in require or ())
    ]
    items = list(laps.iterlaps(require))
    assert [index for index, _ in items] == keep
    for index, lap in items:
        _assert_same_lap(lap, PolarsLap(laps.slice(index, 1), session=session, name=index))


def test_a_loop_over_values_and_telemetry_slices_nothing(slices):
    session = _Session()
    laps = _laps(session)
    speeds = []
    for _, lap in laps.iterlaps():
        assert lap["Driver"] == lap.Driver == lap.get("Driver")
        tel = lap.telemetry
        assert type(tel) is PolarsTelemetry
        speeds.append(tel["Speed"][0])
    assert speeds == [1.0, 2.0, 1.0, 2.0, 1.0, 2.0]
    assert session.asked == [("VER", 1), ("VER", 2), ("LEC", 1), ("LEC", 2), ("HAM", 1), ("HAM", 2)]
    assert slices == []


def test_the_frame_is_sliced_once_at_the_lap_row(slices):
    lap = list(_laps().iterlaps())[3].lap
    lap.name = "renamed"  # the public name does not steer the slice
    frame = lap.frame
    assert lap.frame is frame
    assert slices == [3]
    assert frame.row(0, named=True) == lap.to_dict()


def test_the_frame_matches_the_row_after_the_parent_changes_in_place():
    laps = _laps()
    walk = laps.iterlaps()
    first = next(walk).lap
    laps.drop_in_place("Compound")
    laps.insert_column(0, pl.Series("Extra", range(6)))
    laps[0, "LapNumber"] = 99
    for lap in (first, next(walk).lap):
        assert lap.frame.columns == list(lap) == _table().columns
        assert lap.frame.row(0, named=True)["LapNumber"] == lap.lap_number
    assert first.lap_number == 1


def test_rows_are_independent_of_each_other_and_of_to_dict():
    laps = [lap for _, lap in _laps().iterlaps()]
    laps[0].to_dict()["Driver"] = "XXX"
    assert laps[0]["Driver"] == "VER"
    assert laps[0]["LapNumber"] != laps[1]["LapNumber"]


def test_a_lap_without_the_session_it_needs_still_raises(slices):
    plain = _laps(_Session()).filter(pl.col("Driver") == "VER")
    lap = next(iter(plain.f1.iterlaps())).lap
    with pytest.raises(ValueError, match=r"telemetry needs the session"):
        _ = lap.telemetry
    assert slices == []
    # A frame that was read answers the check itself, as before.
    lap.frame._detached = None
    assert lap.telemetry.height == 0


def test_a_detached_lap_has_empty_telemetry():
    lap = next(_laps().iterlaps()).lap
    assert lap.telemetry.height == 0
    assert lap.session is None


def _pickled(lap: PolarsLap) -> PolarsLap:
    return pickle.loads(pickle.dumps(lap))


@pytest.mark.parametrize("read_first", [False, True])
@pytest.mark.parametrize("clone", [copy.copy, copy.deepcopy, _pickled])
def test_copies_keep_the_row_and_the_frame(clone, read_first):
    lap = list(_laps().iterlaps())[4].lap
    if read_first:
        _ = lap.frame
    twin = clone(lap)
    assert repr(twin) == repr(lap)
    assert_frame_equal(twin.frame, lap.frame)
    assert twin.telemetry.height == 0


def test_the_public_constructor_sets_its_frame(slices):
    one = _table().slice(4, 1)  # a row without NaN (NaN != NaN)
    lap = PolarsLap(one, name=4)
    assert lap.frame.row(0, named=True) == lap.to_dict()
    assert slices == []
    with pytest.raises(ValueError, match="exactly one row"):
        PolarsLap(_table())


@pytest.mark.parametrize("call", ["get_car_data", "get_pos_data", "get_weather_data"])
def test_a_walks_lap_reads_as_a_lap_on_its_own(monkeypatch, call):
    """These calls slice the lap's frame on first use."""
    session = _Cdn(monkeypatch).session("polars")
    laps = session.laps
    pad = {} if call == "get_weather_data" else {"pad": 1, "pad_side": "both"}
    position, lap = next(iter(laps.iterlaps()))
    assert "_frame" not in lap.__dict__
    alone = PolarsLap(laps.slice(position, 1), session=session, name=position)
    got, expected = getattr(lap, call)(**pad), getattr(alone, call)(**pad)
    assert type(got) is type(expected)
    if isinstance(expected, pl.DataFrame):
        assert_frame_equal(got, expected, check_exact=True)
    else:
        assert got == expected

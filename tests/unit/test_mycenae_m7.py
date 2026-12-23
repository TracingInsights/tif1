"""Mycenae M7: the polars laps build runs no query plan and gives the same frame.

``_process_lap_df_stepwise`` still runs the expression pipeline, so it is the
reference for the eager ``Series`` kernels of ``_process_polars_laps``.
"""

from __future__ import annotations

import random
from typing import Any

import pytest

from tif1 import core
from tif1.config import get_config
from tif1.core_utils import helpers
from tif1.core_utils.constants import LAP_PAYLOAD_KEYS
from tif1.core_utils.helpers import (
    _create_lap_df,
    _normalize_lap_payload_polars,
    _process_lap_df,
    _process_lap_df_stepwise,
    _process_polars_laps,
)

pl = pytest.importorskip("polars")

DATES = ["2025-04-13T15:03:49.174000000", "2025-04-13T15:05:36.030000001"]


@pytest.fixture(autouse=True)
def _polars_loaded():
    assert helpers._ensure_polars_available()


@pytest.fixture
def plans(monkeypatch):
    """The query plans collected while the test runs."""
    seen: list[int] = []
    for name in ("_collect_eager", "collect"):
        original = getattr(pl.LazyFrame, name)

        def spy(self, *args, _original=original, **kwargs):
            seen.append(1)
            return _original(self, *args, **kwargs)

        monkeypatch.setattr(pl.LazyFrame, name, spy)
    return seen


def _payload(n: int = 6, code: str = "VER") -> dict[str, Any]:
    return {
        "time": [95.1005, "None", 80.25, 79.9, 90.123, 88.0][:n],
        "lap": list(range(1, n + 1)),
        "compound": ["SOFT", "None", "HARD", "HARD", "SOFT", "SOFT"][:n],
        "stint": [1] * n,
        "s1": ["None", 20.968, 21.5, 21, 22.1, 23.4][:n],
        "pb": [True, False, None, True, False, True][:n],
        "sesT": [500.125 + 80 * i for i in range(n)],
        "drv": [code] * n,
        "dNum": ["1"] * n,
        "pout": ["None"] * n,
        "fresh": [True] * n,
        "lSD": [DATES[0], "None", DATES[1], *DATES, DATES[0]][:n],
        "del": [None, False, True, None, False, False][:n],
        "delR": ["None"] * n,
        "wWD": [270] * n,
        "wR": [False] * n,
    }


def _merged(*payloads: tuple[dict, str, str]) -> dict[str, list]:
    return core._merge_lap_payloads(
        [(_normalize_lap_payload_polars(data), code, team) for data, code, team in payloads]
    )


def _assert_same(got: Any, ref: Any) -> None:
    assert type(got) is type(ref)
    assert got.schema == ref.schema
    assert got.columns == ref.columns
    assert got.rows() == ref.rows()
    for name, dtype in ref.schema.items():
        if dtype.is_temporal():  # rows() cuts nanoseconds to microseconds
            assert got[name].cast(pl.Int64).to_list() == ref[name].cast(pl.Int64).to_list(), name


def _outcome(build: Any) -> Any:
    try:
        return build()
    except Exception as exc:
        return exc


@pytest.mark.parametrize("categorical", [False, True])
def test_session_laps_build_runs_no_query_plan(monkeypatch, plans, categorical):
    monkeypatch.setitem(get_config()._config, "polars_lap_categorical", categorical)
    merged = _merged((_payload(), "VER", "Red Bull"), (_payload(4, "LEC"), "LEC", "Ferrari"))
    frame = pl.DataFrame(merged, strict=False)
    got = _process_polars_laps(frame, merged)
    assert plans == []
    _assert_same(got, _process_lap_df_stepwise(frame, "polars"))
    assert plans  # the reference runs plans, so the spy sees them


def test_ergast_shaped_laps_run_no_query_plan(plans):
    n = 5
    payload = {key: [None] * n for key in LAP_PAYLOAD_KEYS}
    payload.update(
        time=[90.5, 88.123, None, 87.0, 86.999], lap=list(range(1, n + 1)), drv=["MSC"] * n
    )
    merged = _merged((payload, "MSC", "Ferrari"))
    frame = pl.DataFrame(merged, strict=False)
    got = _process_polars_laps(frame, merged)
    assert plans == []
    _assert_same(got, _process_lap_df_stepwise(frame, "polars"))
    assert plans  # the reference runs plans, so the spy sees them


@pytest.mark.parametrize("n", [0, 1, 6])
def test_one_driver_laps_run_no_query_plan(plans, n):
    data = _payload(n)
    got_raw = _create_lap_df(data, "VER", "Red Bull", "polars")
    got = _process_lap_df(got_raw, "polars")
    assert plans == []
    ref_raw = pl.DataFrame(_normalize_lap_payload_polars(data), strict=False).with_columns(
        [pl.lit("VER").alias("Driver"), pl.lit("Red Bull").alias("Team")]
    )
    _assert_same(got_raw, ref_raw)
    _assert_same(got, _process_lap_df_stepwise(ref_raw, "polars"))


@pytest.mark.parametrize("team", ["", None, "None"])
@pytest.mark.parametrize("data", [{}, {"time": [90.5, 91.0]}, {"time": 90.5}])
def test_one_driver_laps_of_odd_payloads(data, team):
    got = _create_lap_df(data, "VER", team, "polars")
    ref = pl.DataFrame(_normalize_lap_payload_polars(data), strict=False).with_columns(
        [pl.lit("VER").alias("Driver"), pl.lit(team).alias("Team")]
    )
    _assert_same(got, ref)


SECONDS = [
    [0.0000000005, 0.0000000015, 0.0000000025, -0.0000000005, -0.0000000015],  # ties
    [5400.0000000005, 7199.999999999, None],
    [float("nan"), 1.0],
    [float("nan"), float("nan")],
    [float("inf"), 1.0],
    [2251799.8, 2251799.9, -2251800.1],  # either side of the 2**51 ns limit
    [1e30],
    [1, 2, None],
    [10**20, 1],
    [None, None],
    ["1.5", "abc", None],
    [True, False],
    ["", " none ", "90.5"],
]
FLAGS = [[1, 0, None], [1.5, 0.0], ["true", "x"], [None, None], [True, None], ["None", " NULL "]]
STAMPS = [
    DATES,
    [None, None],
    ["2025-04-13T15:03:49", "x"],
    ["x", DATES[0]],
    ["None", DATES[0]],
    ["2025-04-13", None],
    ["2025-04-13T15:03:49.174Z"],
    ["2025-04-13T15:03:49.174+02:00"],  # as long as the canonical spelling
    [DATES[0], "2025-04-13T15:03:49.174Z"],
    ["x"],
    ["2025-02-30T15:03:49.174000000"],
    ["2025-02-30T15:03:49.174000000", DATES[0]],
    ["2025-04-13 15:03:49.174000000", DATES[0]],
    [1.5, 2.0],
    [20250413],
]


@pytest.mark.parametrize(
    ("column", "values"),
    [
        *[(c, v) for c in ("time", "sesT", "pout", "Time", "LapTimeSeconds") for v in SECONDS],
        *[(c, v) for c in ("pb", "del", "wR") for v in FLAGS],
        *[("lSD", v) for v in STAMPS],
        *[("Team", v) for v in (["", "Ferrari"], [" NaN", None], ["None"])],
    ],
)
def test_every_column_matches_the_expression_path(column, values):
    data = {"lap": list(range(len(values))), column: values}
    if column == "LapTimeSeconds":
        data["time"] = [1.5] * len(values)
    frame = pl.DataFrame(data, strict=False)
    ref = _outcome(lambda: _process_lap_df_stepwise(frame, "polars"))
    for source in (None, data):
        got = _outcome(lambda source=source: _process_polars_laps(frame, source))
        if isinstance(ref, Exception):
            assert type(got) is type(ref), (got, ref)
        else:
            _assert_same(got.fill_nan(-1.0), ref.fill_nan(-1.0))


def test_rounding_matches_series_round():
    rng = random.Random(7)
    seconds = [rng.uniform(-8000, 8000) for _ in range(20000)]
    seconds += [round(value, 3) for value in seconds]
    seconds += [(k + 0.5) / 1e9 for k in range(-500, 500)]
    column = pl.Series("Time", seconds)
    got = helpers._polars_seconds_to_duration(column)
    want = (column * 1_000_000_000).round().cast(pl.Int64)
    assert got.dtype == pl.Duration("ns")
    assert got.cast(pl.Int64).to_list() == want.to_list()


@pytest.mark.parametrize("team", [5, None, "Ferrari"])
def test_any_team_label_keeps_the_laps(team):
    """``pl.lit`` took a number; a strict text column would raise and lose the laps."""
    got = _create_lap_df(_payload(3), "VER", team, "polars")
    assert got.height == 3
    assert got["Team"].to_list() == [team] * 3

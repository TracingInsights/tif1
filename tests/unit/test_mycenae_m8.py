"""Mycenae M8: track status and weather samples of a polars session without numpy.

``PolarsTelemetry.add_track_status`` and ``get_weather_data`` run on Series
kernels, lists and ``bisect``. Each is checked against the numpy searches it
replaces (the reference functions below), and a child process checks that
numpy stays unloaded.
"""

from __future__ import annotations

import json
import os
import random
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import polars as pl
import pytest

import tif1
from tif1 import models_polars as mp
from tif1.models_polars import PolarsLap, PolarsLaps, PolarsTelemetry

_NS = pl.Duration("ns")


def assert_same(result: pl.DataFrame, reference: pl.DataFrame) -> None:
    assert result.schema == reference.schema
    for column in reference.columns:
        assert list(map(repr, result[column].to_list())) == list(
            map(repr, reference[column].to_list())
        ), column


def clock(values: list[int | None], name: str = "Time") -> pl.Series:
    """A nanosecond clock from microseconds (what a Python ``timedelta`` can hold)."""
    return pl.Series(name, values, dtype=pl.Int64).cast(pl.Duration("us")).cast(_NS)


# --------------------------------------------------------------------------- #
# Track status
# --------------------------------------------------------------------------- #


def reference_status(events: list[tuple[int | None, str | None]], samples: list[int | None]):
    """The numpy search: last event at or before each sample, floored at the first."""
    known = [(t, s) for t, s in events if t is not None]
    if not known:
        return ["1"] * len(samples)
    event_ns = np.array([t for t, _ in known], dtype=np.int64)
    values = np.array([event_ns[0] if v is None else v for v in samples], dtype=np.int64)
    index = np.maximum(np.searchsorted(event_ns, values, side="right") - 1, 0)
    return [known[i][1] for i in index]


def tagged(
    events: list[tuple[int | None, str | None]],
    samples: list[int | None],
    column: str = "SessionTime",
) -> pl.Series:
    table = pl.DataFrame(
        [
            clock([t for t, _ in events]),
            pl.Series("Status", [s for _, s in events], dtype=pl.String),
        ]
    )
    frame = pl.DataFrame([clock(samples, column)])
    session = SimpleNamespace(track_status=table)
    return PolarsTelemetry._from_frame(frame, session, "VER").add_track_status()["TrackStatus"]


@pytest.mark.parametrize("seed", range(40))
def test_track_status_matches_the_numpy_search(seed):
    rng = random.Random(seed)
    times: list[Any] = sorted(rng.sample(range(100), rng.randint(1, 12)))
    events = [(t, rng.choice(["1", "2", "4", "5", "6", None])) for t in times]
    if seed % 4 == 1:  # an event without a time is skipped
        events.insert(rng.randrange(len(events) + 1), (None, "7"))
    low, high = sorted(rng.sample(range(-10, 115), 2))
    samples: list[Any] = [rng.randint(low, high) for _ in range(rng.randint(1, 60))]
    if seed % 3:
        samples.sort()
    if seed % 5 == 2:
        samples[rng.randrange(len(samples))] = None
    result = tagged(events, samples)
    assert result.dtype == pl.String
    assert result.to_list() == reference_status(events, samples)


@pytest.mark.parametrize(
    "samples",
    [[], [None], [None, None], [5], [10], [20], [9, 10, 11], [None, 25, 15], [30, 5]],
)
def test_track_status_edges(samples):
    events = [(10, "1"), (20, "2")]
    result = tagged(events, samples)
    assert result.dtype == pl.String
    assert result.to_list() == reference_status(events, samples)


def test_track_status_without_event_times_is_green():
    assert tagged([(None, "4")], [1, 2]).to_list() == ["1", "1"]


def test_track_status_of_unordered_events():
    assert tagged([(20, "2"), (10, "1")], [5, 15, 25]).to_list() == ["1", "1", "2"]


def test_track_status_on_numeric_seconds():
    table = pl.DataFrame([clock([0, 2_000_000]), pl.Series("Status", ["1", "4"])])
    frame = pl.DataFrame({"Time": [0.5, None, 2.0, 3.0]})
    tel = PolarsTelemetry._from_frame(frame, SimpleNamespace(track_status=table), "VER")
    assert tel.add_track_status()["TrackStatus"].to_list() == ["1", "1", "4", "4"]


# --------------------------------------------------------------------------- #
# Weather
# --------------------------------------------------------------------------- #


def reference_rows(
    times: list[int | None], starts: list[int | None], ends: list[int | None]
) -> list[int | None]:
    """The two numpy searches of the replaced ``_weather_sample_positions``."""
    present = np.array([t is not None for t in times], dtype=bool)
    values = np.array([0 if t is None else t for t in times], dtype=np.int64)
    order = np.flatnonzero(present)
    order = order[np.argsort(values[order], kind="stable")]
    keys = values[order]
    n = keys.size
    if n == 0:
        return [None] * len(starts)
    start = np.array([0 if v is None else v for v in starts], dtype=np.int64)
    end = np.array([0 if v is None else v for v in ends], dtype=np.int64)
    has_start = np.array([v is not None for v in starts], dtype=bool)
    has_end = np.array([v is not None for v in ends], dtype=bool)
    first = np.searchsorted(keys, start, side="left")
    after_end = np.searchsorted(keys, end, side="right")
    take_first = has_start & has_end & (first < n) & (keys[np.minimum(first, n - 1)] <= end)
    take_last = ~take_first & has_end & (after_end > 0)
    rows = np.where(take_first, first, np.where(take_last, after_end - 1, -1))
    return [None if row < 0 else int(order[row]) for row in rows]


def weather_table(times: list[int | None]) -> pl.DataFrame:
    n = len(times)
    return pl.DataFrame(
        [
            clock(times),
            pl.Series("AirTemp", [20.0 + i for i in range(n)], dtype=pl.Float64),
            pl.Series("Humidity", [None if i % 3 == 0 else 1.0 * i for i in range(n)], pl.Float64),
            pl.Series("Rainfall", [i % 2 == 0 for i in range(n)], dtype=pl.Boolean),
            pl.Series("WindDirection", list(range(n)), dtype=pl.Int64),
        ]
    )


def laps_frame(starts: list[int | None], ends: list[int | None], weather: Any) -> PolarsLaps:
    frame = pl.DataFrame([clock(starts, "LapStartTime"), clock(ends, "Time")])
    return PolarsLaps._from_frame(frame, SimpleNamespace(weather_data=weather))


@pytest.mark.parametrize("seed", range(40))
def test_weather_samples_match_the_numpy_searches(seed):
    rng = random.Random(seed)
    times: list[Any] = [rng.randrange(0, 60) for _ in range(rng.randint(1, 15))]  # ties too
    if seed % 3:
        times.sort()
    if seed % 4 == 1:
        times[rng.randrange(len(times))] = None
    starts: list[Any] = []
    ends: list[Any] = []
    for _ in range(rng.randint(1, 30)):
        start = rng.randrange(-5, 65)
        starts.append(None if rng.random() < 0.15 else start)
        ends.append(None if rng.random() < 0.15 else start + rng.randrange(-3, 12))
    weather = weather_table(times)
    laps = laps_frame(starts, ends, weather)
    result = laps.get_weather_data()

    rows = reference_rows(times, starts, ends)
    columns = {
        name: [None if row is None else weather[name][row] for row in rows]
        if name in weather.columns
        else [None] * len(rows)
        for name in mp._WEATHER_SAMPLE_SCHEMA
    }
    assert_same(result, pl.DataFrame(columns, schema=mp._WEATHER_SAMPLE_SCHEMA))
    for position in range(laps.height):  # the one-lap form picks the same sample
        lap = PolarsLap(laps.slice(position, 1), laps.session)
        assert lap.get_weather_data() == result.row(position, named=True)


def test_weather_samples_of_no_laps_and_of_a_table_without_times():
    schema = mp._WEATHER_SAMPLE_SCHEMA
    empty = laps_frame([], [], weather_table([1, 2])).get_weather_data()
    assert empty.height == 0
    assert dict(empty.schema) == schema
    unknown = laps_frame([1], [2], weather_table([None, None])).get_weather_data()
    assert dict(unknown.schema) == schema
    assert unknown.row(0) == (None,) * len(schema)


# --------------------------------------------------------------------------- #
# Imports
# --------------------------------------------------------------------------- #

_CHILD = """
import json, sys
from types import SimpleNamespace
import polars as pl
from tif1.models_polars import PolarsLaps, PolarsTelemetry

def clock(name, values):
    return pl.Series(name, values, dtype=pl.Int64).cast(pl.Duration("ns"))

session = SimpleNamespace(
    track_status=pl.DataFrame([clock("Time", [0, 20, 40]), pl.Series("Status", ["1", "2", "1"])]),
    weather_data=pl.DataFrame([clock("Time", [None, 5, 30]), pl.Series("AirTemp", [1.0, 2.0, 3.0])]),
)
tel = PolarsTelemetry._from_frame(
    pl.DataFrame([clock("SessionTime", [None, *range(0, 60, 2)])]), session, "VER"
)
status = tel.add_track_status()["TrackStatus"].to_list()
laps = PolarsLaps._from_frame(
    pl.DataFrame([clock("LapStartTime", [0, None, 50]), clock("Time", [10, 35, None])]), session
)
air = laps.get_weather_data()["AirTemp"].to_list()
print(json.dumps({"status": status, "air": air, "modules": sorted(
    m for m in ("numpy", "pandas", "pyarrow") if m in sys.modules)}))
"""


def test_track_status_and_weather_leave_numpy_unloaded(tmp_path):
    package_root = str(Path(tif1.__file__).resolve().parent.parent)
    env = dict(
        os.environ,
        PYTHONPATH=package_root,
        HOME=str(tmp_path),
        USERPROFILE=str(tmp_path),
        TIF1_PRELOAD_IMPORTS="0",
    )
    done = subprocess.run(
        [sys.executable, "-c", _CHILD],
        capture_output=True,
        text=True,
        encoding="utf-8",
        env=env,
        cwd=tmp_path,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    report = json.loads(done.stdout.splitlines()[-1])
    assert report["modules"] == []
    assert report["status"] == ["1"] * 11 + ["2"] * 10 + ["1"] * 10
    assert report["air"] == [2.0, 3.0, None]

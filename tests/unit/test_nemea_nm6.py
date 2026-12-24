"""``tif1.utils``: a pandas-free import, polars laps in ``delta_time``, ISO dates."""

from __future__ import annotations

import datetime as dt
import subprocess
import sys
from types import SimpleNamespace
from typing import Any

import numpy as np
import pandas as pd
import polars as pl
import pytest

from tif1 import utils
from tif1.models_polars import PolarsTelemetry

N = 40


def _tel(step_ns: int = 125_000_123, **columns: Any) -> PolarsTelemetry:
    """A lap's telemetry with one column of every dtype the polars backend stores."""
    clock = np.arange(N, dtype="int64") * step_ns
    data = {
        "Date": pl.Series(clock + 1_700_000_000_000_000_000).cast(pl.Datetime("ns")),
        "Time": pl.Series(clock).cast(pl.Duration("ns")),
        "Speed": np.linspace(80.0, 310.0, N),
        "nGear": np.arange(N, dtype="int64") % 8,
        "Brake": np.arange(N) % 3 == 0,
        "Source": pl.Series(["car", "pos"] * (N // 2)).cast(pl.Categorical),
        "DriverAhead": pl.Series(["NOR", None, "LÉC", ""] * (N // 4), dtype=pl.String),
        "Distance": np.arange(N) * 9.7,
    }
    return PolarsTelemetry({**data, **columns}, driver="VER")


def _lap(tel: Any) -> SimpleNamespace:
    return SimpleNamespace(get_car_data=lambda: tel)


def _same(left: pd.DataFrame, right: pd.DataFrame) -> None:
    assert type(left) is type(right)
    pd.testing.assert_frame_equal(left, right, check_exact=True, check_column_type="equiv")
    for name in right.columns:
        assert type(left[name].array) is type(right[name].array)
        if isinstance(right[name].dtype, pd.CategoricalDtype):
            assert left[name].cat.categories.equals(right[name].cat.categories)
            assert left[name].cat.categories.dtype == right[name].cat.categories.dtype
            assert left[name].cat.codes.equals(right[name].cat.codes)


def test_import_and_plain_helpers_load_no_pandas_or_numpy():
    code = (
        "import sys, datetime\n"
        "from tif1.utils import recursive_dict_get, to_timedelta, to_datetime, delta_time\n"
        "assert recursive_dict_get({'a': {'b': 1}}, 'a', 'b') == 1\n"
        "span = datetime.timedelta(seconds=1)\n"
        "assert to_timedelta(span) is span\n"
        "assert not {'pandas', 'numpy', 'polars'} & set(sys.modules)\n"
        "assert type(to_datetime('2020-01-01')).__name__ == 'Timestamp'\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)


def _not_called(*_args: Any, **_kwargs: Any) -> Any:
    raise AssertionError("array conversion")


def test_lap_frames_convert_as_to_pandas_does():
    holes = pl.Series([1.0, float("nan"), None, -0.0] * (N // 4))
    gears = pl.Series([1, None] * (N // 2), dtype=pl.Int64)
    tel = _tel()
    for frame in (
        tel,
        tel.head(0),
        tel.head(1),
        tel.slice(3, 11),
        _tel(Speed=holes, nGear=gears, Brake=gears == 1),
        pl.concat([pl.DataFrame(tel), pl.DataFrame(tel)], rechunk=False),
        PolarsTelemetry(),
    ):
        _same(utils._lap_car_data(_lap(frame)), pl.DataFrame.to_pandas(frame))


def test_another_frame_library_is_converted_without_options():
    frame = pd.DataFrame({"Distance": [1.0]})
    assert utils._lap_car_data(_lap(SimpleNamespace(to_pandas=lambda: frame))) is frame


def test_delta_time_of_polars_laps_matches_the_converted_frames():
    ref, comp = _tel(), _tel(126_000_321)
    delta, ref_tel, comp_tel = utils.delta_time(_lap(ref), _lap(comp))
    frames = (pl.DataFrame.to_pandas(ref), pl.DataFrame.to_pandas(comp))
    expected = utils.delta_time(*frames)[0]
    pd.testing.assert_series_equal(delta, expected, check_exact=True)
    _same(ref_tel, frames[0])
    _same(comp_tel, frames[1])


@pytest.mark.parametrize("plain", [False, True])
def test_delta_time_takes_polars_telemetry_frames(plain):
    """A polars frame in place of a lap gave an empty result before."""
    ref, comp = _tel(), _tel(130_000_456)
    expected = utils.delta_time(_lap(ref), _lap(comp))
    frames = [pl.DataFrame(tel.to_dict()) for tel in (ref, comp)] if plain else [ref, comp]
    result = utils.delta_time(*frames)
    assert len(result[0]) == N
    pd.testing.assert_series_equal(result[0], expected[0], check_exact=True)
    for frame, wanted in zip(result[1:], expected[1:], strict=True):
        assert frame["Distance"].tolist() == wanted["Distance"].tolist()


def test_delta_time_of_a_polars_column_stays_empty():
    delta, reference, compared = utils.delta_time(pl.Series([1.0, 2.0]), pl.Series([1.0]))
    assert (len(delta), len(reference), len(compared)) == (0, 0, 0)


def test_returned_frames_do_not_share_the_lap_data():
    tel = _tel()
    before = tel.clone()
    _, frame, _ = utils.delta_time(_lap(tel), _lap(tel))
    for name, value in (("Speed", -1.0), ("nGear", -1), ("Brake", True), ("Distance", 0.0)):
        frame.loc[:, name] = value
    assert tel.equals(before)


def _outcome(func: Any, value: Any) -> tuple[Any, ...]:
    try:
        stamp = func(value)
    except Exception as error:
        return type(error), str(error)
    return type(stamp), stamp._value, getattr(stamp, "unit", None), repr(stamp.tzinfo)


@pytest.mark.parametrize(
    "text",
    [
        "2025-05-25",
        "2025-05-25T14:00",
        "2025-05-25 14:00:01",
        "2025-05-25T14:00:01.5",
        "2025-05-25T14:00:01.123456789",
        "2025-05-25T14:00:01.1234567891",
        "2025-05-25T14:00:00Z",
        "2025-05-25T14:00:00z",
        "2025-05-25T14:00:00.123+05:30",
        "2025-05-25T14:00:00-00:00",
        "2025-05-25T14:00:00+14:60",
        "2025-05-25T14:00:00+24:00",
        "2025-13-01",
        "2025-02-30",
        "2025-05-25T24:00:00",
        "9999-12-31T23:59:59.999999999",
        "0000-01-01",
        "0001-01-01T00:00:00+02:00",
        "20250525",
        "25/05/2025",
        "2025-05-25\n",
        "",
        "garbage",
        np.str_("2025-05-25"),
        dt.datetime(2025, 5, 25, fold=1),  # noqa: DTZ001
    ],
)
@pytest.mark.filterwarnings("ignore::UserWarning")
def test_to_datetime_matches_pandas(text):
    assert _outcome(utils.to_datetime, text) == _outcome(pd.to_datetime, text)


def test_iso_dates_skip_the_array_conversion(monkeypatch):
    monkeypatch.setattr(pd, "to_datetime", _not_called)
    assert utils.to_datetime("2025-05-25T14:00:00Z") == pd.Timestamp("2025-05-25", tz="UTC") + (
        pd.Timedelta(14, "h")
    )

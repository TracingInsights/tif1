"""``to_pandas()`` of the polars model frames on one thread (Nemea NM8), offline.

The reference everywhere is polars' own threaded conversion, the route the
override replaces for frames of ordinary size.
"""

from __future__ import annotations

import datetime as dt
import subprocess
import sys
from typing import Any

import pytest

pl = pytest.importorskip("polars")
pd = pytest.importorskip("pandas")

from tif1 import models_polars as mp  # noqa: E402
from tif1.core_utils import backend_conversion  # noqa: E402
from tif1.core_utils.constants import SERIAL_TO_PANDAS_MAX_ROWS  # noqa: E402

START = dt.datetime(2025, 4, 13, 15)  # noqa: DTZ001 - timing data is naive


def _frame(rows: int = 5) -> Any:
    """Every column type of the laps, telemetry and results frames, with and without gaps."""

    def gaps(values: list) -> list:
        return [None if i % 3 == 1 else value for i, value in enumerate(values)]

    ints = list(range(rows))
    floats = [i / 3 for i in ints]
    texts = [("VER", "Kimi Räikkönen", "")[i % 3] for i in ints]
    flags = [i % 2 == 0 for i in ints]
    clocks = [dt.timedelta(milliseconds=81_234 + i) for i in ints]
    dates = [START + clock for clock in clocks]
    columns: dict[str, Any] = {}
    for name, values, dtype in (
        ("Int", ints, pl.Int64),
        ("Float", floats, pl.Float64),
        ("Text", texts, pl.String),
        ("Flag", flags, pl.Boolean),
        ("Clock", clocks, pl.Duration("ns")),
        ("Date", dates, pl.Datetime("ns")),
        ("Source", texts, pl.Categorical),
    ):
        columns[name] = pl.Series(name, values, dtype=dtype)
        columns[f"{name}Gaps"] = pl.Series(f"{name}Gaps", gaps(values), dtype=dtype)
        columns[f"{name}Null"] = pl.Series(f"{name}Null", [None] * rows, dtype=dtype)
    columns["NaN"] = pl.Series("NaN", [float("nan")] * rows, dtype=pl.Float64)
    return pl.DataFrame(columns)


def _assert_identical(frame: Any, reference: Any) -> None:
    assert type(frame) is type(reference) is pd.DataFrame
    pd.testing.assert_frame_equal(
        frame,
        reference,
        check_exact=True,
        check_index_type="exact",
        check_column_type="exact",
        check_freq=True,
    )
    assert type(frame.index) is type(reference.index)
    assert [str(d) for d in frame.dtypes] == [str(d) for d in reference.dtypes]


@pytest.fixture
def conversions(monkeypatch):
    """The keyword arguments every ``polars.DataFrame.to_pandas`` call receives."""
    calls: list[dict] = []
    original = pl.DataFrame.to_pandas

    def spy(self, **kwargs):
        calls.append(kwargs)
        return original(self, **kwargs)

    monkeypatch.setattr(pl.DataFrame, "to_pandas", spy)
    return calls


@pytest.mark.parametrize("cls", [mp.PolarsLaps, mp.PolarsTelemetry, mp.PolarsSessionResults])
@pytest.mark.parametrize("rows", [0, 1, 5, 500])
@pytest.mark.parametrize("extension", [False, True])
def test_same_frame_as_polars(cls, rows: int, extension: bool) -> None:
    plain = _frame(rows)
    reference = pl.DataFrame.to_pandas(plain, use_pyarrow_extension_array=extension)
    model = cls._adopt(plain)
    _assert_identical(model.to_pandas(use_pyarrow_extension_array=extension), reference)


def test_chunks_objects_and_no_columns() -> None:
    chunked = pl.concat([_frame(4), _frame(3)], rechunk=False)
    _assert_identical(
        mp.PolarsLaps._adopt(chunked).to_pandas(), pl.DataFrame.to_pandas(chunked, use_threads=True)
    )
    objects = _frame(3).with_columns(pl.Series("Obj", [{1}, None, "x"], dtype=pl.Object))
    _assert_identical(
        mp.PolarsLaps._adopt(objects).to_pandas(), pl.DataFrame.to_pandas(objects, use_threads=True)
    )
    empty = pl.DataFrame()
    _assert_identical(mp.PolarsLaps._adopt(empty).to_pandas(), pl.DataFrame.to_pandas(empty))


def test_one_thread_unless_large_or_asked(conversions) -> None:
    small = mp.PolarsLaps._adopt(pl.DataFrame({"a": [1, 2]}))
    small.to_pandas()
    small.to_pandas(use_threads=True)
    limit = pl.DataFrame({"a": range(SERIAL_TO_PANDAS_MAX_ROWS)})
    mp.PolarsLaps._adopt(limit).to_pandas()
    large = pl.DataFrame({"a": range(SERIAL_TO_PANDAS_MAX_ROWS + 1)})
    mp.PolarsLaps._adopt(large).to_pandas()
    assert [call.get("use_threads") for call in conversions] == [False, True, False, None]


def test_other_arguments_reach_pyarrow(conversions) -> None:
    frame = pl.DataFrame({"day": [dt.date(2025, 4, 13)]})
    converted = mp.PolarsLaps._adopt(frame).to_pandas(date_as_object=True)
    assert converted["day"].tolist() == [dt.date(2025, 4, 13)]
    assert conversions[0]["date_as_object"] is True


@pytest.mark.parametrize("use_pyarrow", [True, False])
def test_conversion_helper(conversions, use_pyarrow: bool) -> None:
    plain = _frame()
    _assert_identical(
        backend_conversion.polars_to_pandas(plain, use_pyarrow=use_pyarrow),
        plain.to_pandas(use_pyarrow_extension_array=use_pyarrow),
    )
    assert conversions[0]["use_threads"] is False
    large = pl.DataFrame({"a": range(SERIAL_TO_PANDAS_MAX_ROWS + 1)})
    backend_conversion.polars_to_pandas(large, use_pyarrow=use_pyarrow)
    assert "use_threads" not in conversions[-1]


def test_pandas_loads_only_in_the_call() -> None:
    code = (
        "import sys, polars as pl\n"
        "from tif1 import models_polars as mp\n"
        "laps = mp.PolarsLaps(pl.DataFrame({'a': [1]}))\n"
        "assert 'pandas' not in sys.modules\n"
        "assert laps.to_pandas()['a'].tolist() == [1]\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True, timeout=120)

"""``resample_channels(new_date_ref=...)`` off the pandas chain and the polars query engine.

The answers must be those of the code it replaced: ``_reference`` is the
earlier pandas implementation, and the polars query plan is still the fallback
for unusual frames, so forcing it gives the polars reference.
"""

from __future__ import annotations

import math
import os
import struct
import subprocess
import sys
import textwrap
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import polars as pl
import pytest

from tif1 import models_polars
from tif1.models import Telemetry
from tif1.models_polars import PolarsTelemetry

T0 = pd.Timestamp("2025-04-13 15:00:00")
NAT = np.iinfo("int64").min
SRC = Path(__file__).resolve().parents[2] / "src"


def _reference(tel: Telemetry, new_date_ref: pd.Series) -> Any:
    """The pandas implementation before the source-index gathers."""
    targets = pd.to_datetime(pd.Series(new_date_ref), errors="coerce").dropna()
    new = np.unique(targets.astype("datetime64[ns]").to_numpy().view("i8"))
    base_all = tel._clock_ns("Date")
    positions = np.flatnonzero(base_all != NAT)
    if tel.empty or not len(positions) or not len(new):
        return tel._wrap(tel.iloc[0:0].copy())
    positions = positions[np.argsort(base_all[positions], kind="stable")]
    base = base_all[positions]
    held = np.searchsorted(base, new, side="right") - 1
    new_t = (new - base[0]).astype("float64")
    base_t = (base - base[0]).astype("float64")
    out: dict[str, Any] = {}
    for col, dtype in zip(tel.columns, tel.dtypes, strict=True):
        if col == "Date":
            out[col] = new.view("M8[ns]")
        elif col in ("SessionTime", "Time"):
            clock = tel._clock_ns(col)[positions]
            valid = clock != NAT
            if not valid.any():
                out[col] = np.full(len(new), NAT).view("m8[ns]")
                continue
            anchor = int(clock[valid].min())
            offsets = np.interp(new_t, base_t[valid], (clock[valid] - anchor).astype("float64"))
            out[col] = (np.round(offsets).astype("int64") + anchor).view("m8[ns]")
        elif tel._is_continuous_column(col, dtype):
            values = tel._float_values(col)[positions]
            valid = ~np.isnan(values)
            if not valid.any():
                out[col] = np.full(len(new), np.nan)
                continue
            interpolated = np.interp(new_t, base_t[valid], values[valid])
            if pd.api.types.is_integer_dtype(dtype):
                out[col] = pd.array(np.round(interpolated), dtype=dtype)
            else:
                out[col] = interpolated
        else:
            in_force = tel[col].iloc[positions].reset_index(drop=True).ffill()
            out[col] = in_force.iloc[np.maximum(held, 0)].reset_index(drop=True).bfill()
            if (held < 0).any():
                out[col] = out[col].where(held >= 0, in_force.bfill().iloc[0])
    return tel._wrap(pd.DataFrame(out, columns=tel.columns))


def _bits(value: Any) -> Any:
    if isinstance(value, float):
        return "nan" if math.isnan(value) else struct.pack("d", value)
    return type(value).__name__, repr(value)


def _same_pandas(actual: Any, expected: Any) -> None:
    assert type(actual) is type(expected) is Telemetry
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    for column in expected.columns:
        left, right = actual[column].tolist(), expected[column].tolist()
        assert [_bits(v) for v in left] == [_bits(v) for v in right], column


def _same_polars(actual: pl.DataFrame, expected: pl.DataFrame) -> None:
    assert type(actual) is type(expected) is PolarsTelemetry
    assert actual.schema == expected.schema
    for column in expected.columns:
        left, right = actual[column], expected[column]
        if left.dtype.is_temporal():
            left, right = left.cast(pl.Int64), right.cast(pl.Int64)
        assert [_bits(v) for v in left] == [_bits(v) for v in right], column


def _frame(n: int = 24, *, unsorted: bool = False) -> pd.DataFrame:
    rng = np.random.default_rng(9)
    ns = np.cumsum(rng.integers(100, 400, n)) * 1_000_000 + 17
    ns[5] = ns[4]  # equal timestamps: the later row is in force
    if unsorted:
        ns = rng.permutation(ns)
    gaps = np.arange(n) % 5 == 2
    late = np.arange(n) < 4
    speed = rng.uniform(80, 330, n)
    return pd.DataFrame(
        {
            "Date": T0 + pd.to_timedelta(ns, unit="ns"),
            "SessionTime": pd.to_timedelta(ns + 3_600_000_000_123, unit="ns"),
            "Time": pd.to_timedelta(np.where(gaps, NAT, ns), unit="ns"),
            "Speed": speed,
            "Throttle": np.where(gaps | late, np.nan, rng.uniform(0, 100, n)),
            "RPM": rng.integers(4000, 12000, n),
            "X": np.full(n, np.nan),
            "nGear": pd.array(np.where(late | gaps, None, rng.integers(1, 9, n)), dtype="Int64"),
            "Brake": rng.integers(0, 2, n).astype(bool),
            "DriverAhead": pd.Series(np.where(late | gaps, None, "44"), dtype="str"),
            "Status": pd.Series([None] * n, dtype=object),
            "Driver": ["VER"] * n,
        }
    )


def _targets(frame: pd.DataFrame, which: str) -> pd.Series:
    dates = frame["Date"].sort_values().reset_index(drop=True)
    first, last = dates.iloc[0], dates.iloc[-1]
    return {
        "same": dates,
        "shifted": dates + pd.Timedelta("7ms"),
        "wide": pd.Series(pd.date_range(first - pd.Timedelta("1s"), last + pd.Timedelta("1s"), 57)),
        "before": pd.Series([first - pd.Timedelta("2s"), first - pd.Timedelta(1, "ns")]),
        "before_and_early": pd.Series([first - pd.Timedelta("2s"), first, dates.iloc[1]]),
        "after": pd.Series([last + pd.Timedelta("2s")]),
        "unsorted": pd.Series([last, first, pd.NaT, first, dates.iloc[7] + pd.Timedelta("3ms")]),
        "none": pd.Series([pd.NaT]).astype("M8[ns]"),
    }[which].astype("M8[ns]")


WHICH = ["same", "shifted", "wide", "before", "before_and_early", "after", "unsorted", "none"]


@pytest.mark.parametrize("which", WHICH)
@pytest.mark.parametrize("unsorted", [False, True])
@pytest.mark.parametrize("rows", [0, 1, 24])
def test_pandas_matches_the_replaced_chain(which, unsorted, rows):
    frame = _frame(unsorted=unsorted)
    tel = Telemetry(frame.iloc[:rows])
    ref = _targets(frame, which)
    _same_pandas(tel.resample_channels(new_date_ref=ref), _reference(tel, ref))


@pytest.mark.parametrize("dtype", ["int8", "int64", "Int8", "Float64", "float32", "object"])
@pytest.mark.parametrize("column", ["Speed", "nGear", "Unknown"])
def test_pandas_channel_dtypes(dtype, column):
    frame = _frame()
    values: list[Any] = [(7 * i) % 9 for i in range(len(frame))]
    if dtype not in ("int8", "int64"):
        values[0] = values[6] = None
    tel = Telemetry({"Date": frame["Date"], column: pd.Series(values, dtype=dtype)})
    ref = _targets(frame, "wide")
    _same_pandas(tel.resample_channels(new_date_ref=ref), _reference(tel, ref))


def test_pandas_missing_dates_and_other_clock_kinds():
    frame = _frame()
    frame.loc[[0, 9], "Date"] = pd.NaT
    frame["SessionTime"] = frame["SessionTime"].dt.total_seconds()
    frame["Date"] = frame["Date"].astype("M8[us]")
    tel = Telemetry(frame)
    ref = _targets(_frame(), "wide")
    _same_pandas(tel.resample_channels(new_date_ref=ref), _reference(tel, ref))


@pytest.mark.parametrize(
    ("column", "error"), [("Speed", TypeError), ("Driver", ValueError), ("Date", AttributeError)]
)
@pytest.mark.parametrize("which", ["same", "wide"])
def test_pandas_duplicated_columns_still_raise(column, error, which):
    frame = _frame()
    tel = Telemetry(pd.concat([frame, frame[[column]]], axis=1))
    ref = _targets(frame, which)
    with pytest.raises(error):
        _reference(tel, ref)
    with pytest.raises(error):
        tel.resample_channels(new_date_ref=ref)


def test_pandas_result_shares_nothing_with_its_source():
    frame = _frame()
    tel = Telemetry(frame)
    before = tel.copy()
    ref = _targets(frame, "same")
    out = tel.resample_channels(new_date_ref=ref)
    dates = ref.copy()
    out["Speed"] = 0.0
    out.loc[:, "Brake"] = True
    out.iloc[0, 0] = T0
    pd.testing.assert_frame_equal(tel, before)
    pd.testing.assert_series_equal(ref, dates)


def _polars(frame: pd.DataFrame) -> PolarsTelemetry:
    plain = pl.from_pandas(frame.drop(columns="Status"), nan_to_null=False)
    status = pl.Series("Status", [None] * len(frame), dtype=pl.String)
    # As a tif1 lap frame: ``Source`` and ``Status`` are categoricals.
    source = pl.Series("Source", ["car", "pos"] * len(frame), dtype=pl.Categorical)[: len(frame)]
    ahead = pl.col("DriverAhead").cast(pl.Categorical).alias("Marker")
    plain = plain.with_columns(status, source, ahead, pl.col("Speed").alias("New"))
    return PolarsTelemetry._from_frame(plain)


def _polars_reference(tel: PolarsTelemetry, ref: Any, monkeypatch) -> pl.DataFrame:
    """The answer of the query plan."""
    with monkeypatch.context() as patch:
        patch.setattr(models_polars, "_resample_onto_dates_eager", lambda *_: None)
        return tel.resample_channels(new_date_ref=ref)


def _resample_without_query_plans(tel: PolarsTelemetry, ref: Any, monkeypatch) -> pl.DataFrame:
    def collect(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("a query plan ran")

    with monkeypatch.context() as patch:
        patch.setattr(pl.LazyFrame, "collect", collect)
        patch.setattr(pl.LazyFrame, "_collect_eager", collect, raising=False)
        return tel.resample_channels(new_date_ref=ref)


@pytest.mark.parametrize("which", WHICH)
@pytest.mark.parametrize("rows", [1, 24])
def test_polars_matches_the_query_plan_without_running_one(which, rows, monkeypatch):
    frame = _frame()
    tel = _polars(frame)[:rows]
    ref = pl.from_pandas(_targets(frame, which))
    expected = _polars_reference(tel, ref, monkeypatch)
    _same_polars(_resample_without_query_plans(tel, ref, monkeypatch), expected)


@pytest.mark.parametrize("unit", ["us", "ms"])
def test_polars_coarser_dates(unit, monkeypatch):
    frame = _frame()
    tel = _polars(frame)
    ref = pl.from_pandas(_targets(frame, "shifted")).cast(pl.Datetime(unit))
    expected = _polars_reference(tel, ref, monkeypatch)
    _same_polars(tel.resample_channels(new_date_ref=ref), expected)


@pytest.mark.parametrize("change", ["unsorted", "null_date", "us_clock", "zoned_ref", "no_rows"])
def test_polars_unusual_input_goes_to_the_plan(change, monkeypatch):
    frame = _frame(unsorted=change == "unsorted")
    tel = _polars(frame)
    ref = pl.from_pandas(_targets(frame, "wide"))
    if change == "null_date":
        frame.loc[3, "Date"] = pd.NaT
        tel = _polars(frame)
    elif change == "us_clock":
        tel = PolarsTelemetry._from_frame(tel.with_columns(pl.col("Time").cast(pl.Duration("us"))))
    elif change == "zoned_ref":
        ref = ref.dt.replace_time_zone("Asia/Kolkata")
    elif change == "no_rows":
        tel = tel[:0]
    assert models_polars._resample_onto_dates_eager(tel, ref) is None
    expected = _polars_reference(tel, ref, monkeypatch)
    _same_polars(tel.resample_channels(new_date_ref=ref), expected)


def test_polars_resample_imports_neither_numpy_nor_pandas():
    code = """
        import datetime as dt, sys
        import polars as pl
        from tif1.models_polars import PolarsTelemetry
        dates = pl.Series("Date", [dt.datetime(2025, 4, 13, 15, 0, s) for s in range(9)])
        tel = PolarsTelemetry({
            "Date": dates.cast(pl.Datetime("ns")), "Speed": [float(s) for s in range(9)],
            "nGear": [None, 2, 3, None, 5, 6, 7, 8, 8], "Driver": ["VER"] * 9,
        })
        ref = [dt.datetime(2025, 4, 13, 15, 0, s, 500_000) for s in (0, 3, 20)]
        out = tel.resample_channels(new_date_ref=ref)
        assert out["Speed"].to_list() == [0.5, 3.5, 8.0]
        assert out["nGear"].to_list() == [2, 3, 8]
        print([m for m in ("numpy", "pandas", "pyarrow") if m in sys.modules])
    """
    env = dict(os.environ, PYTHONPATH=str(SRC))
    child = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code)],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    assert child.returncode == 0, child.stderr
    assert child.stdout.strip() == "[]"


@pytest.mark.parametrize("how", ["new_date_ref", "rule"])
@pytest.mark.parametrize("kind", ["timezone", "period"])
def test_pandas_columns_that_need_a_2d_block(how, kind):
    """A 1-D block for these dtypes broke the next row selection."""
    frame = _frame()
    dates = pd.to_datetime(frame["Date"]).ffill().bfill()
    frame["Extra"] = dates.dt.tz_localize("UTC") if kind == "timezone" else dates.dt.to_period("s")
    tel = Telemetry(frame)
    if how == "rule":
        out = tel.resample_channels(rule="100ms")
    else:
        out = tel.resample_channels(new_date_ref=_targets(frame, "shifted"))
    assert len(out) > 1
    assert out["Extra"].dtype == frame["Extra"].dtype
    keep = np.arange(len(out)) % 2 == 0
    assert len(out[keep]) == keep.sum()
    assert out.take([0])["Extra"].iloc[0] == out["Extra"].iloc[0]
    assert len(pd.concat([out, out])) == 2 * len(out)


def test_pandas_result_has_its_own_axes():
    frame = _frame()
    tel = Telemetry(frame)
    ref = _targets(frame, "shifted")
    first = tel.resample_channels(new_date_ref=ref)
    first.index.name = "sample"
    first.columns.name = "channel"
    second = tel.resample_channels(new_date_ref=ref)
    assert second.index.name is None
    assert second.columns.name is None
    assert tel.columns.name is None

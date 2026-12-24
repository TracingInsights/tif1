"""The results table builds its two ``str`` indexes from Arrow buffers (Nemea NF1).

``pd.Index(labels)`` runs ``pyarrow.array``, whose first call in a process
imports pyarrow's pandas shim and sets up Arrow's memory pool. The buffer route
must give the frame the pandas constructor gives.
"""

from __future__ import annotations

import math
import pickle
import subprocess
import sys

import numpy as np
import pandas as pd
import pytest

from tif1.core_utils import ergast_results as er
from tif1.core_utils.pandas_blocks import _str_index


def _pandas_built(rows):
    """The frame as the pandas constructor builds it from named columns."""
    columns, order = er._result_columns(rows)
    index = pd.Index(
        er.unique_driver_labels(
            [(str(columns["DriverNumber"][i]), str(columns["Abbreviation"][i])) for i in order]
        ),
        name=None,
    )
    return pd.DataFrame(
        {
            column: (
                pd.Series(array[order], index=index, dtype=object, copy=False)
                if column in er._STR_SET
                else pd.Series(array[order], index=index, copy=False)
            )
            for column, array in columns.items()
        },
        index=index,
        copy=False,
    )


def _row(number, code, position, **extra):
    return {
        "DriverNumber": number,
        "Abbreviation": code,
        "TeamName": "Team",
        "FirstName": "Kimi",
        "LastName": "Räikkönen",
        "Position": position,
        "Status": "Finished",
        "Points": 1.0,
        "Time": pd.Timedelta(seconds=5000 + position) if not math.isnan(position) else pd.NaT,
        **extra,
    }


CASES = {
    "race": [_row("1", "VER", 2.0), _row("81", "PIA", 1.0), _row("18", "STR", math.nan)],
    "one row": [_row("7", "RAI", 1.0)],
    "shared car": [_row("4", "FAN", 1.0), _row("4", "MUS", 2.0), _row("4", "FAN", 3.0)],
    "non-ascii and empty labels": [_row("é1", "ÉÉÉ", 1.0), _row("", "", 2.0), _row("日", "", 3.0)],
    "missing status": [_row("1", "VER", 1.0, Status=None), _row("2", "SAR", 2.0)],
    "only status missing": [{"DriverNumber": "1", "Abbreviation": "VER", "Position": 1.0}],
    "quali times": [
        _row("1", "VER", 1.0, Q1=pd.Timedelta(seconds=90), Q2=pd.NaT),
        _row("2", "SAR", 2.0, Q1=pd.NaT, Q2=pd.NaT),
    ],
}


def _assert_same_axis(actual: pd.Index, expected: pd.Index) -> None:
    assert type(actual) is type(expected)
    assert actual.dtype == expected.dtype
    assert getattr(actual.dtype, "storage", None) == getattr(expected.dtype, "storage", None)
    assert repr(getattr(actual.dtype, "na_value", None)) == repr(
        getattr(expected.dtype, "na_value", None)
    )
    assert actual.name is None
    assert actual.names == expected.names
    assert actual.tolist() == expected.tolist()
    assert all(type(label) is str for label in actual)
    assert actual.equals(expected)
    assert repr(actual) == repr(expected)


def _assert_same_frame(actual: pd.DataFrame, expected: pd.DataFrame) -> None:
    pd.testing.assert_frame_equal(
        actual, expected, check_index_type="exact", check_column_type="exact"
    )
    _assert_same_axis(actual.index, expected.index)
    _assert_same_axis(actual.columns, expected.columns)
    layout = [
        [(str(b.dtype), b.values.shape, b.mgr_locs.as_array.tolist()) for b in frame._mgr.blocks]
        for frame in (actual, expected)
    ]
    assert layout[0] == layout[1]
    assert repr(actual) == repr(expected)


@pytest.mark.parametrize("name", CASES)
def test_frame_equals_the_pandas_built_frame(name):
    actual, expected = er.finalize_results_frame(CASES[name]), _pandas_built(CASES[name])
    _assert_same_frame(actual, expected)
    _assert_same_frame(pickle.loads(pickle.dumps(actual)), expected)


def test_lookups_and_operations_on_the_built_axes():
    actual, expected = er.finalize_results_frame(CASES["race"]), _pandas_built(CASES["race"])
    for read in (
        lambda f: f.loc["1"],
        lambda f: f.loc[["81", "1"]],
        lambda f: f["Position"],
        lambda f: f[["Abbreviation", "Points"]],
        lambda f: f.reset_index(),
        lambda f: f.sort_index(),
        lambda f: f.rename(columns={"Points": "P"}, index={"1": "33"}),
        lambda f: f.T,
        lambda f: pd.concat([f, f]),
        lambda f: f.assign(New=1),
        lambda f: f.drop(columns="Status").drop(index="1"),
        lambda f: f.set_index("Abbreviation"),
    ):
        left, right = read(actual), read(expected)
        if isinstance(left, pd.Series):
            pd.testing.assert_series_equal(left, right, check_index_type="exact")
        else:
            pd.testing.assert_frame_equal(left, right, check_index_type="exact")
    assert "1" in actual.index
    assert "99" not in actual.index
    with pytest.raises(KeyError):
        actual.loc["99"]


def test_index_names_do_not_leak_between_frames():
    first = er.finalize_results_frame(CASES["race"])
    first.columns.name = first.index.name = "mine"
    second = er.finalize_results_frame(CASES["race"])
    assert second.columns.name is None
    assert second.index.name is None


@pytest.mark.parametrize("labels", [[], ["a"], ["", "", "x"], ["1", "é", "日本", "🏎"], ["a\x00b"]])
def test_str_index_equals_the_pandas_index(labels):
    _assert_same_axis(_str_index(labels), pd.Index(labels, name=None))


def test_str_index_leaves_other_string_storage_to_pandas(monkeypatch):
    with pd.option_context("mode.string_storage", "python"):
        _assert_same_axis(_str_index(["1", "44"]), pd.Index(["1", "44"]))
    # ``future.infer_string`` off: the dtype has no Arrow storage.
    monkeypatch.setattr(pd.api.types, "pandas_dtype", lambda _name: np.dtype(object))
    assert _str_index(["1", "44"]).equals(pd.Index(["1", "44"]))


def test_str_index_leaves_a_lone_surrogate_to_pandas():
    labels = ["1", "\ud800"]
    outcomes = []
    for build in (_str_index, pd.Index):
        try:
            index = build(labels)
            outcomes.append((index.dtype, index.tolist()))
        except UnicodeError as exc:
            outcomes.append(type(exc))
    assert outcomes[0] == outcomes[1]


_CHILD = """
import sys
import pandas as pd, pyarrow as pa
from tif1.core_utils import ergast_results as er
shim = {"pyarrow.pandas_compat", "pyarrow.vendored.version"}
before = shim & set(sys.modules), pa.default_memory_pool().max_memory()
rows = [{"DriverNumber": str(n), "Abbreviation": f"D{n}", "Position": float(n)} for n in range(20)]
frame = er.finalize_results_frame(rows)
assert frame.loc["3", "Abbreviation"] == "D3"
after = shim & set(sys.modules), pa.default_memory_pool().max_memory()
print("same" if after == before else f"{before} -> {after}")
"""


def test_building_results_leaves_pyarrow_conversion_unused():
    """Neither the pandas shim of pyarrow nor its default memory pool is needed."""
    done = subprocess.run(
        [sys.executable, "-c", _CHILD], capture_output=True, text=True, check=False
    )
    assert done.returncode == 0, done.stderr[-2000:]
    assert done.stdout.strip() == "same"

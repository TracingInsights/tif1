"""Nemea NF3: the ``str`` column of a driver row is built on pyarrow's system allocator."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from tif1.core_utils import frame_codec
from tif1.core_utils.gc_control import suspend_gc

CASES = {
    "no_nulls": (["1", "44", "ALB"], [0, 1, 1, 2, 0]),
    "some_nulls": (["1", "44"], [-1, 0, -1, 1, 1, -1]),
    "all_nulls": (["1"], [-1, -1, -1]),
    "no_categories": ([], [-1, -1]),
    "empty": (["1"], []),
    "empty_no_categories": ([], []),
    "non_ascii": (["é", "", "日本"], [2, 1, 0, -1, 0]),
}


def _public(cats: list[str], codes: np.ndarray) -> pd.Series:
    """The column through pandas' public constructor."""
    values = [None if code < 0 else cats[code] for code in codes.tolist()]
    return pd.Series(values, dtype="str")


@pytest.mark.parametrize("case", CASES)
def test_string_column_matches_public_constructor(case: str) -> None:
    cats, raw = CASES[case]
    codes = np.array(raw, dtype="int32")
    got = frame_codec._decode_str(cats, codes)
    expected = _public(cats, codes)
    assert type(got) is type(expected.array)
    assert got.dtype == expected.dtype
    assert got._pa_array.type == pa.large_string()
    # The buffers as ``Array.take`` on the default pool lays them out.
    mask = codes < 0
    indices = pa.array(codes, type=pa.int32(), mask=mask if mask.any() else None)
    before = pd.arrays.ArrowStringArray(
        pa.array(cats, type=pa.large_string()).take(indices), dtype=got.dtype
    )
    assert got._pa_array.num_chunks == before._pa_array.num_chunks
    assert got._pa_array.null_count == before._pa_array.null_count
    assert got._pa_array.equals(before._pa_array)
    pd.testing.assert_series_equal(pd.Series(got), expected)


def test_string_column_does_not_use_the_default_pool() -> None:
    codes = np.arange(50_000, dtype="int32") % 21 - 1
    cats = [str(i) for i in range(20)]
    frame_codec._decode_str(cats, codes)  # the first call resolves the dtype
    pool = pa.default_memory_pool()
    before = pool.total_bytes_allocated() if hasattr(pool, "total_bytes_allocated") else 0
    with suspend_gc():  # a collection could free the arrays of an earlier test
        held = pool.bytes_allocated()
        column = frame_codec._decode_str(cats, codes)
        now = pool.bytes_allocated()
    assert now == held
    if before:
        assert pool.total_bytes_allocated() == before
    assert len(column) == len(codes)


def test_string_column_is_writable() -> None:
    column = frame_codec._decode_str(["1", "44"], np.array([0, 1, -1], dtype="int32"))
    column[0] = "81"
    assert column.tolist()[:2] == ["81", "44"]

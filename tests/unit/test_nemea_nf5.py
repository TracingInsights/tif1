"""Nemea NF5: the first telemetry frame of a pandas process builds its strings
without pyarrow's default memory pool and without pyarrow's pandas shim.
"""

from __future__ import annotations

import os
import pickle
import subprocess
import sys

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from tif1.core_utils import pandas_blocks

COLUMNS = ["Time", "Speed", "nGear", "DriverAhead", "Größe"]


def _reference(labels: list[str], codes: np.ndarray) -> pd.arrays.ArrowStringArray:
    """The same column through ``pa.array`` and ``take``."""
    codes = np.asarray(codes, dtype=np.int32)
    indices = pa.array(codes, type=pa.int32(), mask=codes < 0)
    return pd.arrays.ArrowStringArray(
        pa.array(labels, type=pa.large_string()).take(indices),
        dtype=pd.StringDtype("pyarrow", na_value=np.nan),
    )


@pytest.mark.parametrize(
    ("labels", "codes"),
    [
        (["1", "44", "4"], [0, 1, 1, 2, 0]),
        (["1", "44", "4"], [0, -1, 1, -1, 2, 0, 0, -1, 1]),
        (["1"], [0]),
        (["1"], [-1]),
        (["1", "44"], [-1] * 12),
        ([], [-1, -1]),
        (["1", "44"], []),
        ([], []),
        (["é", "日本", "", "x"], [3, 2, 1, 0, -1, 1]),
    ],
)
def test_str_array_equals_the_pyarrow_build(labels, codes):
    codes = np.array(codes, dtype=np.int32)
    built = pandas_blocks._str_array(labels, codes)
    expected = _reference(labels, codes)
    built._pa_array.validate(full=True)
    assert type(built) is type(expected)
    assert built.dtype == expected.dtype
    assert built._pa_array.type == expected._pa_array.type
    assert built._pa_array.equals(expected._pa_array)
    assert built._pa_array.null_count == expected._pa_array.null_count
    pd.testing.assert_extension_array_equal(built, expected)
    pd.testing.assert_extension_array_equal(pickle.loads(pickle.dumps(built)), expected)
    pd.testing.assert_extension_array_equal(built[1:], expected[1:])


def test_str_array_takes_strided_and_wide_codes():
    codes = np.array([0, 9, 1, 9, -1, 9, 1, 9], dtype=np.int64)[::2]
    built = pandas_blocks._str_array(["1", "44"], codes)
    pd.testing.assert_extension_array_equal(built, _reference(["1", "44"], codes))


def test_str_array_does_not_follow_later_writes_to_the_codes():
    codes = np.array([0, 1, 0], dtype=np.int32)
    built = pandas_blocks._str_array(["1", "44"], codes)
    codes[:] = 1
    assert list(built) == ["1", "44", "1"]


@pytest.mark.parametrize(
    "columns", [COLUMNS, ["Time"], ["a", "a"], [], ["Time", 1], [1, 2], ["Time", None]]
)
def test_str_index_equals_the_pandas_index(columns):
    built = pandas_blocks._str_index(columns)
    pd.testing.assert_index_equal(built, pd.Index(list(columns)), exact=True)
    assert built.dtype == pd.Index(list(columns)).dtype
    assert type(built.array) is type(pd.Index(list(columns)).array)


@pytest.mark.filterwarnings("ignore:The 'future.infer_string' option is deprecated")
@pytest.mark.parametrize(
    ("option", "value"), [("future.infer_string", False), ("mode.string_storage", "python")]
)
def test_str_index_follows_the_pandas_string_options(option, value):
    with pd.option_context(option, value):
        built = pandas_blocks._str_index(COLUMNS)
        expected = pd.Index(list(COLUMNS))
        assert built.dtype == expected.dtype
        assert getattr(built.dtype, "storage", None) == getattr(expected.dtype, "storage", None)
        pd.testing.assert_index_equal(built, expected, exact=True)


_FRESH_PROCESS = """
import sys
import numpy as np
import pyarrow as pa
from tif1.core_utils.helpers import _create_telemetry_df
from tif1.core_utils.json_utils import DictionaryChannel
from tif1.core_utils import pandas_blocks

payload = {
    "time": np.array([0.0, 0.1, 0.2]),
    "speed": np.array([250.0, 251.0, 252.0]),
    "gear": np.array([7, 8, 8]),
    "DriverAhead": DictionaryChannel(np.array([0, -1, 1], dtype=np.int32), ["1", "44"]),
}
frame = _create_telemetry_df(payload, "VER", 5, "pandas", clock=(10**9, 10**18))
assert frame is not None and len(frame) == 3
assert pandas_blocks._DIRECT_BLOCKS_OK is True
assert str(frame["DriverAhead"].dtype) == "str"
pool = pa.default_memory_pool()
print(pool.backend_name, pool.max_memory(), "pyarrow.pandas_compat" in sys.modules)
"""


def test_first_telemetry_frame_leaves_the_arrow_pool_and_the_shim_alone():
    """On fragmented memory the pool's first allocation stalls for 4-65 ms."""
    done = subprocess.run(
        [sys.executable, "-c", _FRESH_PROCESS],
        capture_output=True,
        text=True,
        env=dict(os.environ),
        check=False,
    )
    assert done.returncode == 0, done.stderr
    backend, peak, shim = done.stdout.split()
    assert shim == "False"
    if backend != "system":  # there the default pool is the one the build asks
        assert peak == "0"

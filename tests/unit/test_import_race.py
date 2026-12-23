import sys
import types

import pandas as pd
import pytest


@pytest.mark.parametrize("name", ["pandas", "numpy"])
def test_a_module_another_thread_is_importing_is_not_read(monkeypatch, name):
    # A notebook's preload thread lists the module before it has its classes.
    from tif1.core_utils import ergast_results, helpers
    from tif1.core_utils.lazy_import import is_pandas_frame, is_pandas_series

    frame = pd.DataFrame({"a": [1]})
    assert is_pandas_frame(frame)
    assert is_pandas_series(frame["a"])
    assert ergast_results._is_missing(pd.NaT)
    monkeypatch.setattr(helpers, "_TELEMETRY_CHANNEL_TYPES", None)
    monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    if name == "pandas":
        assert is_pandas_frame(object()) is False
        assert is_pandas_series(object()) is False
        assert ergast_results._is_missing("x") is False
        assert ergast_results._is_missing(float("nan")) is True
    else:
        assert helpers._telemetry_channel_types() == (list, helpers.DictionaryChannel)
        assert helpers._TELEMETRY_CHANNEL_TYPES is None

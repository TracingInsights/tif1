"""Paros: joined pandas telemetry has the same text dtypes whichever way it was built.

``laps.telemetry`` without ``load()`` builds one frame from the lap payloads.
Its ``Source`` and ``Status`` came back as ``str``, while the laps' own frames,
and the same read after ``load()``, hold objects. ``DriverAhead`` differed when
the driver had a lap with nobody ahead.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
import pytest

from tif1 import async_fetch, core
from tif1.core_utils import merged_telemetry
from tif1.core_utils.helpers import (
    _create_telemetry_df,
    _driver_ahead_as_joined_laps,
    _merge_telemetry_payloads,
    _telemetry_frame_from_merged,
)

from .test_native_decoder import _payload
from .test_polars_session_wiring import TEL_SAMPLES, _Cdn

TEXT = ("Driver", "Status", "Source", "DriverAhead")
AHEAD = {
    "somebody": [["44"] * 4, ["16", "16", "1", "1"]],
    "some samples alone": [["None", "44", "44", "44"], ["16", None, "1", "1"]],
    "one lap alone": [["44"] * 4, ["None"] * 4, ["None", "1", "1", "1"]],
    "every lap alone": [["None"] * 4, ["None"] * 4],
    "only nulls": [[None] * 4, ["44"] * 4],
}


def _entries(case: str, *, native: bool) -> list[tuple[str, int, dict[str, Any]]]:
    return [
        ("VER", lap, _payload(4, ahead, native=native))
        for lap, ahead in enumerate(AHEAD[case], start=1)
    ]


@pytest.mark.parametrize("native", [True, False])
@pytest.mark.parametrize("case", sorted(AHEAD))
def test_the_joined_frame_has_the_columns_of_the_joined_lap_frames(case, native):
    entries = _entries(case, native=native)
    laps = [_create_telemetry_df(payload, d, lap, "pandas") for d, lap, payload in entries]
    expected = pd.concat(laps, ignore_index=True)
    built = _telemetry_frame_from_merged(_merge_telemetry_payloads(entries))
    built = _driver_ahead_as_joined_laps(built, entries)
    for name in TEXT:
        pd.testing.assert_series_equal(built[name], expected[name], check_exact=True)
        nulls = [type(value) for value in expected[name] if not isinstance(value, str)]
        assert [type(value) for value in built[name] if not isinstance(value, str)] == nulls


def test_the_batch_builders_agree_on_the_constants():
    entries = [
        (driver, lap, {**payload, **dict.fromkeys(("x", "y", "z"), payload["speed"])})
        for driver, lap, payload in _entries("somebody", native=True)
    ]
    fast = merged_telemetry.merged_pandas_telemetry(entries, [None] * len(entries))
    slow = _telemetry_frame_from_merged(_merge_telemetry_payloads(entries))
    assert fast is not None
    for frame in (fast, slow):
        assert {frame[name].dtype for name in ("Driver", "Source", "Status")} == {np.dtype(object)}
        assert set(frame["Source"]) == {"merged"}
        assert set(frame["Status"]) == {"OnTrack"}


@pytest.mark.parametrize("alone", [False, True])
def test_a_read_without_load_has_the_dtypes_of_a_read_after_load(monkeypatch, alone):
    cdn = _Cdn(monkeypatch)
    monkeypatch.setattr(async_fetch, "fetch_multiple_async", core.fetch_multiple_async)
    if alone:
        cdn.payloads["VER/2_tel.json"]["tel"]["driver_ahead"] = ["None"] * TEL_SAMPLES
    direct = cdn.session("pandas").laps.pick_drivers("VER").telemetry
    session = cdn.session("pandas")
    session.load(telemetry="eager", weather=False, messages=False)
    loaded = session.laps.pick_drivers("VER").telemetry
    assert len(direct) == len(loaded) == 3 * TEL_SAMPLES
    assert dict(direct.dtypes) == dict(loaded.dtypes)
    assert direct["Status"].dtype == object
    assert (direct["DriverAhead"].dtype == object) is alone
    pd.testing.assert_frame_equal(pd.DataFrame(direct), pd.DataFrame(loaded), check_exact=True)


def test_a_lap_without_rows_has_no_say_in_the_dtype():
    empty = {"time": [], "driver_ahead": [], "DriverAhead": []}
    entries = [("VER", 1, empty), ("VER", 2, _payload(4, ["44"] * 4, native=False))]
    built = _telemetry_frame_from_merged(_merge_telemetry_payloads(entries))
    dtype = built["DriverAhead"].dtype
    assert str(dtype) != "object"
    assert _driver_ahead_as_joined_laps(built, entries)["DriverAhead"].dtype == dtype

"""Compare the model frames' ``to_pandas()`` with polars' own over real cached laps (Nemea NM8).

Values, dtypes, index, class, block layout and writability of every laps, results and
telemetry frame of three sessions, NumPy and Arrow dtypes. Warm and offline:
PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true python tools/perf/nemea_nm8_parity.py
"""

import pandas as pd
import polars as pl

import tif1

compared = 0


def layout(frame) -> list:
    return [
        (
            str(block.values.dtype),
            block.shape,
            list(block.mgr_locs.as_array),
            getattr(getattr(block.values, "flags", None), "writeable", None),
        )
        for block in frame._mgr.blocks
    ]


def check(frame, tag: str) -> None:
    global compared
    for extension in (False, True):
        ours = frame.to_pandas(use_pyarrow_extension_array=extension)
        theirs = pl.DataFrame.to_pandas(
            frame, use_pyarrow_extension_array=extension, use_threads=True
        )
        assert type(ours) is type(theirs), tag
        pd.testing.assert_frame_equal(
            ours, theirs, check_exact=True, check_index_type="exact", check_column_type="exact"
        )
        assert layout(ours) == layout(theirs), tag
        compared += 1


for name in ("R", "Q", "FP2"):
    session = tif1.get_session(2025, 4, name, lib="polars")
    session.load(telemetry=False)
    for frame in (session.laps, session.results, session.laps.head(0), session.laps.head(1)):
        check(frame, name)
    if name == "FP2":  # cached without telemetry
        continue
    for driver in session.drivers:
        laps = session.laps.pick_drivers(driver)
        check(laps, driver)
        fastest = laps.pick_fastest() if len(laps) else None
        if fastest is not None:
            check(fastest.get_telemetry(), driver)
            check(fastest.get_car_data(), driver)
    check(session.laps.pick_drivers("VER").telemetry, "VER")
print("compared", compared, "frames, 0 differ")

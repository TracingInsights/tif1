"""FL1: ``car_data`` after the script edited ``session.laps``, as digests to compare two trees.

Race and qualifying of the cache in TIF1_CACHE_DIR, offline, pandas. Every edit gets a session of its
own and reads all drivers, forward or backward. The arrays of every returned frame are then
overwritten in place and a new session of the same process reads the first drivers again. Uses the digest
of nemea_nm3_parity.py (values, dtypes, index, columns, class, attributes, block layout).

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_fl1_parity.py --out a.json
    python tools/perf/nemea_nm3_parity.py --compare a.json b.json
"""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd
from nemea_nm3_parity import digest

import tif1


def plain(laps):
    return laps


def text_driver(laps):
    laps["Driver"] = laps["Driver"].astype(object)
    return laps


def float_laps(laps):
    numbers = laps["LapNumber"].astype("float64")
    numbers.iloc[3] = np.nan
    laps["LapNumber"] = numbers
    return laps


def missing(laps):
    laps.loc[laps.index[5], "LapNumber"] = pd.NA
    laps.loc[laps.index[7], "Driver"] = None
    return laps


def shuffled(laps):
    order = np.random.default_rng(7).permutation(len(laps))
    return laps.iloc[order]


def filtered(laps):
    return laps[laps["LapNumber"].astype("float64") % 3 != 1]


def doubled(laps):
    return pd.concat([laps, laps.iloc[::9]])


def renumbered(laps):
    laps["LapNumber"] = laps["LapNumber"] + 1  # the last lap of a driver is not stored
    return laps


def moved_start(laps):
    laps["LapStartTime"] = laps["LapStartTime"] + pd.Timedelta(seconds=3)
    return laps


EDITS = (
    plain,
    text_driver,
    float_laps,
    missing,
    shuffled,
    filtered,
    doubled,
    renumbered,
    moved_start,
)


def overwrite(frame) -> None:
    for name in frame.columns:
        column = frame[name]
        for source in (column.to_numpy(), column.values, getattr(column.array, "_data", None)):
            if isinstance(source, np.ndarray) and len(source):
                values = source.view()
                try:
                    values.flags.writeable = True
                except ValueError:
                    continue
                values[:] = values[::-1].copy()


def answer(session, driver) -> str:
    try:
        return digest(session.car_data[driver])
    except Exception as e:  # the exception is part of the answer
        return f"{type(e).__name__}: {e}"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    out: dict[str, str] = {}
    for ident in ("R", "Q"):
        for number, change in enumerate(EDITS):
            session = tif1.get_session(2025, 4, ident, lib="pandas")
            edited = change(session.laps)
            if edited is not session.laps:
                session._laps = edited
            drivers = list(session.drivers)[:: -1 if number % 2 else 1]
            for driver in drivers:
                out[f"{ident} {change.__name__} {driver}"] = answer(session, driver)
            for driver in drivers[:4]:
                overwrite(session.car_data[driver])
            again = tif1.get_session(2025, 4, ident, lib="pandas")
            for driver in drivers[:4]:
                out[f"{ident} {change.__name__} {driver} again"] = answer(again, driver)
                out[f"{ident} {change.__name__} {driver} laps"] = digest(
                    again.laps.pick_drivers(driver).telemetry
                )
    args.out.write_text(json.dumps(out), encoding="utf-8")
    print(len(out), "surfaces,", len(set(out.values())), "different,", end=" ")
    print(sum(len(v) != 64 for v in out.values()), "exceptions")


if __name__ == "__main__":
    main()

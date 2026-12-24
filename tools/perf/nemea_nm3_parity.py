"""Nemea NM3: ``Laps.telemetry`` surfaces of a tree, as digests to compare with another tree.

Reads the race and qualifying of the cache in TIF1_CACHE_DIR offline (pandas): whole drivers,
lap subsets, laps out of order, one lap, an edited ``LapStartTime``, several drivers,
``car_data`` before and after ``.telemetry``. Every selection is read three times and the
returned frame is edited in between, so a frame that shares state with a kept one shows.

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_nm3_parity.py --out a.json
    python tools/perf/nemea_nm3_parity.py --compare a.json b.json
"""

import argparse
import hashlib
import json
from pathlib import Path


def digest(frame) -> str:
    import numpy as np

    parts = [type(frame).__name__, repr(getattr(frame, "driver", None)), repr(frame.attrs)]
    parts += [type(frame.index).__name__, repr(frame.index), repr(frame.index.name)]
    parts += [repr(frame.columns), repr(frame.columns.name), str(frame.flags)]
    parts += [str([(b.dtype, b.mgr_locs.as_array.tolist()) for b in frame._mgr.blocks])]
    state = hashlib.sha256("|".join(parts).encode())
    for name in frame.columns:
        column = frame[name]
        state.update(f"{name}{column.dtype}{type(column.array).__name__}".encode())
        values = column.to_numpy()
        if values.dtype == object:
            seen: dict = {}  # value -> code; nan and None stay apart
            codes = [
                seen.setdefault((type(v), repr(v) if isinstance(v, float) else v), len(seen))
                for v in values
            ]
            state.update(np.asarray(codes, dtype="int32").tobytes() + repr(list(seen)).encode())
        else:
            state.update(np.ascontiguousarray(values).tobytes())
    return state.hexdigest()


def edit(frame) -> None:
    if not len(frame):
        return
    frame.loc[frame.index[0], "Speed"] = -1.0
    frame.iloc[-1, frame.columns.get_loc("nGear")] = 0
    frame["Added"] = 1
    frame["Time"] = frame["Time"] * 2
    del frame["RPM"]
    frame.sort_values("Speed", inplace=True)
    frame.index.name = "edited"
    frame.columns.name = "edited"
    frame.attrs["edited"] = True


def collect(every: int) -> dict[str, str]:
    import warnings

    import pandas as pd

    import tif1

    warnings.simplefilter("ignore")  # the deprecated ``inplace`` edits
    out: dict[str, str] = {}
    for ident in ("R", "Q"):
        for load in (True, False):
            for car_first in (True, False):
                session = tif1.get_session(2025, 4, ident, lib="pandas")
                if load:
                    session.load()
                laps = session.laps
                tag = f"{ident} load={load} car_first={car_first}"
                for driver in session.drivers[::every]:
                    rows = laps.pick_drivers(driver)
                    if not len(rows):
                        continue
                    moved = rows.copy()
                    moved["LapStartTime"] = moved["LapStartTime"] - pd.Timedelta(seconds=7)
                    unknown = rows.copy()
                    unknown["LapStartTime"] = pd.Series(pd.NaT, index=rows.index, dtype="m8[ns]")
                    picks = {
                        "all": rows,
                        "head": rows.iloc[:5],
                        "gap": rows.iloc[[0, 1, len(rows) // 2, len(rows) - 1]],
                        "back": rows.iloc[::-1],
                        "twice": rows.iloc[[0, 0]],
                        "one": rows.iloc[[len(rows) // 2]],
                        "none": rows.iloc[:0],
                        "moved": moved,
                        "unknown start": unknown,
                    }
                    if car_first:
                        out[f"{tag} {driver} car_data"] = digest(session.car_data[driver])
                    for name, pick in picks.items():
                        for turn in range(3):
                            tel = pick.iloc[:].telemetry
                            out[f"{tag} {driver} {name} {turn}"] = digest(tel)
                            edit(tel)
                    if not car_first:
                        out[f"{tag} {driver} car_data"] = digest(session.car_data[driver])
                    out[f"{tag} {driver} get_telemetry"] = digest(rows.iloc[:].get_telemetry())
                    out[f"{tag} {driver} pad"] = digest(rows.iloc[2:4].get_car_data(pad=5))
                two = laps.pick_drivers(session.drivers[:2]).get_car_data()
                out[f"{tag} two drivers"] = digest(two)
    return out


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path)
    parser.add_argument("--every", type=int, default=3, help="read every n-th driver")
    parser.add_argument("--compare", nargs=2, type=Path)
    args = parser.parse_args()
    if args.compare:
        left, right = (json.loads(p.read_text(encoding="utf-8")) for p in args.compare)
        names = sorted(set(left) | set(right))
        diff = [name for name in names if left.get(name) != right.get(name)]
        print(f"{len(diff)} of {len(names)} surfaces differ")
        for name in diff[:40]:
            print("  ", name)
        raise SystemExit(bool(diff))
    args.out.write_text(json.dumps(collect(args.every)), encoding="utf-8")


if __name__ == "__main__":
    main()

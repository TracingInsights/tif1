"""Nemea NM3: where a repeated ``laps.pick_drivers(d).telemetry`` spends its time (pandas).

Runs in one fresh process on the cache in TIF1_CACHE_DIR, offline. For every round it prints
the wall of the loop over the first drivers, then the self-measured share of the steps
(selection, row read + decompress, decode, gather, clock, join). The steps are timed by
wrapping the functions, so run it for the split and use mycenae_ab.py for the A/B.

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_nm3_phases.py [--drivers 6] [--rounds 4] [--session R] [--car-data]
"""

import argparse
import time
from collections import defaultdict

SPENT: dict[str, float] = defaultdict(float)


def _timed(owner, name, label):
    inner = getattr(owner, name)
    static = isinstance(vars(owner).get(name), staticmethod) if isinstance(owner, type) else False

    def wrapper(*args, **kwargs):
        start = time.perf_counter()
        try:
            return inner(*args, **kwargs)
        finally:
            SPENT[label] += (time.perf_counter() - start) * 1000

    setattr(owner, name, staticmethod(wrapper) if static else wrapper)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--drivers", type=int, default=6)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--session", default="R")
    parser.add_argument("--car-data", action="store_true", help="read car_data[d] first")
    args = parser.parse_args()

    import tif1
    from tif1 import cache, models
    from tif1.core_utils import frame_codec

    session = tif1.get_session(2025, 4, args.session, lib="pandas")
    session.load()
    laps = session.laps
    drivers = session.drivers[: args.drivers]

    _timed(cache.Cache, "get_driver_merged_frame", "tier row (all)")
    _timed(cache, "_huge_page_decompress", "  decompress (huge)") if hasattr(
        cache, "_huge_page_decompress"
    ) else None
    _timed(frame_codec, "decode_driver_merged", "  decode + gather")
    _timed(frame_codec.DriverFrameSource, "__init__", "    decode")
    _timed(frame_codec.DriverFrameSource, "merged", "    gather")
    _timed(models, "_with_session_clock", "clock")
    _timed(models, "_join_lap_telemetry", "join")

    if args.car_data:
        start = time.perf_counter()
        for driver in drivers:
            session.car_data[driver]
        print(f"car_data: {(time.perf_counter() - start) * 1000:.1f} ms")
    for index in range(args.rounds):
        SPENT.clear()
        start = time.perf_counter()
        rows = 0
        for driver in drivers:
            begin = time.perf_counter()
            subset = laps.pick_drivers(driver)
            SPENT["selection"] += (time.perf_counter() - begin) * 1000
            rows += len(subset.telemetry)
        wall = (time.perf_counter() - start) * 1000
        split = ", ".join(f"{k.strip()} {v:.1f}" for k, v in SPENT.items())
        print(f"round {index + 1}: {wall:.1f} ms, {rows} rows; {split}")


if __name__ == "__main__":
    main()

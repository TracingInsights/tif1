"""Mycenae M15: cost of repeated ``get_fastest_laps_tels`` calls, with an optional profile.

    PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
        python tools/perf/mycenae_m15_probe.py [--lib polars] [--session R] [--load] [--profile N]

``--load`` runs ``session.load()`` and reads ``laps`` first. ``--profile N``
profiles call N (1 = the first) instead of only timing it.
"""

import argparse
import cProfile
import pstats
import sys
import time


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--lib", default="pandas")
    p.add_argument("--session", default="R")
    p.add_argument("--load", action="store_true")
    p.add_argument("--calls", type=int, default=5)
    p.add_argument("--profile", type=int, default=0)
    a = p.parse_args()

    import tif1

    s = tif1.get_session(2025, 4, a.session, lib=a.lib)
    if a.load:
        s.load()
        s.laps  # noqa: B018
    times = []
    before = set(sys.modules)
    for i in range(1, a.calls + 1):
        prof = cProfile.Profile() if i == a.profile else None
        t = time.perf_counter()
        if prof:
            prof.enable()
        s.get_fastest_laps_tels(by_driver=True)
        if prof:
            prof.disable()
        times.append(round((time.perf_counter() - t) * 1000, 1))
        if i == 1:
            new = {m.partition(".")[0] for m in set(sys.modules) - before}
            print("first call imports:", sorted(new))
        if prof:
            pstats.Stats(prof).sort_stats("cumulative").print_stats(45)
    print(a.lib, a.session, "load" if a.load else "no-load", times, "ms")


if __name__ == "__main__":
    main()

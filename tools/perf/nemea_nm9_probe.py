"""NM9 probe: where a pandas `pick_drivers(d).pick_fastest()` loop spends its time.

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_nm9_probe.py [R|Q]

Prints the median ms of each loop over the drivers of 2025 round 4 (first call apart),
then the cost of the parts: the masks, pandas' own take, the row read.
"""

import statistics
import sys
import time

import numpy as np

import tif1


def bench(name, fn, n=30):
    """Print the first call and the median of ``n`` calls."""
    times = []
    for _ in range(n + 1):
        t = time.perf_counter()
        fn()
        times.append((time.perf_counter() - t) * 1000)
    print(f"{name:34} first {times[0]:7.2f}  median {statistics.median(times[1:]):7.3f} ms")


def main():
    """Run the probe."""
    s = tif1.get_session(2025, 4, sys.argv[1] if len(sys.argv) > 1 else "R", lib="pandas")
    s.load(telemetry=False)
    laps, drivers = s.laps, s.drivers
    codes = list(laps["Driver"].unique())
    print(laps.shape, laps["Driver"].dtype, laps["DriverNumber"].dtype, laps["Team"].dtype)
    print(type(laps.index), len(laps._mgr.blocks), laps._mgr.is_consolidated())
    bench("grid loop, numbers", lambda: [s.laps.pick_drivers(d).pick_fastest() for d in drivers])
    bench("grid loop, codes", lambda: [s.laps.pick_drivers(d).pick_fastest() for d in codes])
    bench(
        "grid loop, pick_driver(code)", lambda: [laps.pick_driver(d).pick_fastest() for d in codes]
    )
    bench("s.drivers", lambda: s.drivers)
    bench("20x s.laps", lambda: [s.laps for _ in drivers])
    bench("pick_drivers, numbers", lambda: [laps.pick_drivers(d) for d in drivers])
    bench("pick_drivers, codes", lambda: [laps.pick_drivers(d) for d in codes])
    bench("pick_drivers, 2 codes", lambda: laps.pick_drivers(codes[:2]))
    masks = [(laps["Driver"] == c).to_numpy(dtype=bool) for c in codes]
    bench("  20x take by mask", lambda: [laps[m] for m in masks])
    rows = [np.flatnonzero(m) for m in masks]
    bench("  20x _mgr.take", lambda: [laps._mgr.take(r, axis=1, verify=False) for r in rows])
    bounds = [(int(r[0]), int(r[-1]) + 1) for r in rows]
    bench("  20x iloc[slice]", lambda: [laps.iloc[a:b] for a, b in bounds])
    parts = [laps[m] for m in masks]
    bench("pick_fastest on taken", lambda: [p.pick_fastest() for p in parts])
    cuts = [laps.iloc[a:b] for a, b in bounds]
    bench("pick_fastest on slices", lambda: [p.pick_fastest() for p in cuts])
    bench("  20x iloc[int]", lambda: [p.iloc[3] for p in parts])
    bench("  20x LapTime column", lambda: [p["LapTime"].to_numpy() for p in parts])
    teams = list(s.results["TeamName"])
    bench("pick_teams x20", lambda: [laps.pick_teams(t) for t in teams])
    bench("pick_team x20", lambda: [laps.pick_team(t) for t in teams])
    bench("get_driver x20", lambda: [s.get_driver(d) for d in drivers])
    bench("get_driver + label x20", lambda: [s.get_driver(d)["Abbreviation"] for d in drivers])
    bench("get_driver.laps x20", lambda: [s.get_driver(d).laps for d in drivers])
    bench("pick_laps(5)", lambda: laps.pick_laps(5))
    bench("pick_tyre", lambda: laps.pick_tyre("HARD"))
    bench("pick_compounds", lambda: laps.pick_compounds(["HARD"]))
    bench("pick_quicklaps", lambda: laps.pick_quicklaps())
    bench("pick_track_status", lambda: laps.pick_track_status("1"))
    bench("pick_wo_box", lambda: laps.pick_wo_box())
    bench("pick_accurate", lambda: laps.pick_accurate())


if __name__ == "__main__":
    main()

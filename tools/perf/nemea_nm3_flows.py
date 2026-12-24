"""Nemea NM3: driver telemetry loops, as flows for ``mycenae_ab.py --survey``.

Every flow runs in a fresh offline process on the cache in TIF1_CACHE_DIR. The frames are
dropped inside the loops, as a script that prints or plots one driver at a time does, so
anything a session keeps shows its cost in the first call and in ``rss_mb``.

- ``grid``: ``laps.pick_drivers(d).telemetry`` for every driver, three times (no ``car_data``).
- ``few``: the same for the first six drivers, three times.
- ``one``: one driver, three times.
- ``held``: ``few`` after the laps of three drivers were read one by one (the session then
  holds the decoded rows).
- ``car_first``: ``car_data[d]`` for six drivers, then ``.telemetry`` for the same.
- ``subsets``: another lap selection per call (nothing repeats).

Usage: python tools/perf/nemea_nm3_flows.py --child <flow> <pandas|polars>
"""

import argparse
import json
import resource
import time


def _rss_mb() -> int:
    with open("/proc/self/statm", encoding="utf-8") as statm:
        return int(statm.read().split()[1]) * resource.getpagesize() >> 20


def child(flow: str, lib: str) -> None:
    out: dict = {}

    def step(name, fn, twice=True):
        values = []
        for _ in range(2 if twice else 1):
            start = time.perf_counter()
            fn()
            values.append(round((time.perf_counter() - start) * 1000, 1))
        out[name] = values if twice else values[0]

    begin = time.perf_counter()
    import tif1

    session = tif1.get_session(2025, 4, "R", lib=lib)
    session.load()
    laps = session.laps
    drivers = session.drivers

    def loop(some):
        return [len(laps.pick_drivers(d).telemetry) for d in some]

    if flow == "grid":
        step("telemetry", lambda: loop(drivers))
    elif flow == "few":
        step("telemetry", lambda: loop(drivers[:6]))
    elif flow == "one":
        step("telemetry", lambda: loop(drivers[:1]))
    elif flow == "held":
        for d in drivers[:3]:
            _ = laps.pick_drivers(d).pick_fastest().telemetry
        step("telemetry", lambda: loop(drivers[:6]))
    elif flow == "car_first":
        step("car_data", lambda: [len(session.car_data[d]) for d in drivers[:6]], twice=False)
        step("telemetry", lambda: loop(drivers[:6]))
    elif flow == "subsets":
        ver = laps.pick_drivers("VER")
        step(
            "telemetry",
            lambda: [len(ver.iloc[i : i + 10].telemetry) for i in range(0, 50, 5)],
            twice=False,
        )
    else:
        raise SystemExit(f"unknown flow {flow}")
    if flow in ("grid", "few", "one"):
        some = {"grid": drivers, "few": drivers[:6], "one": drivers[:1]}[flow]
        step("telemetry (3rd)", lambda: loop(some), twice=False)
    out["total"] = round((time.perf_counter() - begin) * 1000, 1)
    out["rss_mb"] = _rss_mb()
    out["peak_mb"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
    print("@@" + json.dumps(out))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--child", nargs=2, required=True)
    child(*parser.parse_args().child)

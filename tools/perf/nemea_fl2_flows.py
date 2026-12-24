"""Flows around the polars `[s.car_data[d] for d in s.drivers]` (Nemea FL2), a survey for mycenae_ab.py.

    python tools/perf/mycenae_ab.py --survey tools/perf/nemea_fl2_flows.py --lib polars --pairs 8 \
        --control-src tools/perf/zz_base_src --candidate-src src --flows loop,ver,first3

One flow per fresh process, 2025 Bahrain race, warm cache, offline. `call` is the measured step, with
`s.drivers` and the first `s.laps` inside it, as in the script; `peak MB` is the peak memory. No flow calls
`load()` except `loaded`: `load()` registers the laps and then reads the rows by another rule.

- loop: every driver of `s.drivers`; first3 / 4 / 5 / 10: the loop stops there; order: every driver, reversed
- quali: the loop on the qualifying session; loaded: the loop after `s.load()`
- ver: one driver; pair: two drivers that do not follow each other
- fastest: the fastest lap of every driver; all: `fetch_all_laps_telemetry()`
- tel3: `.telemetry` of one driver three times (a new laps frame each time), the first and the second call
- then_all: the loop, then `fetch_all_laps_telemetry()`, which cuts the lap frames the loop no longer cuts
- after: the loop, then a distance and a filter over every frame (a layout that is slower to use shows here)
"""

import json
import resource
import sys
import time


def child(flow: str, lib: str) -> None:
    out: dict = {}

    def step(name, fn, times=1):
        spent = []
        for _ in range(times):
            t = time.perf_counter()
            value = fn()
            spent.append(round((time.perf_counter() - t) * 1000, 2))
        out[name] = spent
        return value

    import tif1

    ident = "Q" if flow == "quali" else "R"
    s = step("get_session", lambda: tif1.get_session(2025, 4, ident, lib=lib))
    if flow == "loaded":
        step("load", s.load)
    count = {"first3": 3, "first4": 4, "first5": 5, "first10": 10}.get(flow)
    if count or flow in ("loop", "quali", "loaded", "after", "then_all"):
        frames = step("call", lambda: [s.car_data[d] for d in s.drivers[:count]])
        if flow == "after":
            step("use", lambda: [f.add_distance().filter(f["Speed"] > 100).height for f in frames])
        elif flow == "then_all":
            step("fetch_all", s.fetch_all_laps_telemetry)
    elif flow == "order":
        step("call", lambda: [s.car_data[d] for d in reversed(s.drivers)])
    elif flow == "ver":
        step("call", lambda: s.car_data["VER"])
    elif flow == "pair":
        step("call", lambda: [s.car_data["VER"], s.car_data["HAM"]])
    elif flow == "fastest":
        step(
            "call",
            lambda: [s.laps.pick_drivers(d).pick_fastest().get_car_data() for d in s.drivers],
        )
    elif flow == "all":
        step("call", s.fetch_all_laps_telemetry)
    elif flow == "tel3":
        step("call", lambda: s.laps.pick_drivers("VER").telemetry, times=3)
    out["peak MB"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    print("@@" + json.dumps(out))


if __name__ == "__main__":
    if len(sys.argv) != 4 or sys.argv[1] != "--child":
        raise SystemExit(__doc__)
    child(sys.argv[2], sys.argv[3])

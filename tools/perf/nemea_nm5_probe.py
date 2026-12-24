"""Polars scripts that read one lap per driver after a warm ``load()``, one step per shape.

A survey for ``mycenae_ab.py --survey``. Flow names are ``<shape>_<R|Q>[_np|_pa]`` (2025 Bahrain
race or qualifying; ``_np``/``_pa`` import numpy or pyarrow first):

    loop          the fastest lap's car data of every driver (then nothing else)
    one, two      the same for one or two drivers
    walk          the same laps from ``get_fastest_laps(by_driver=True).iterlaps()``
    index         car data of every lap of the winner, one ``pick_laps(n)`` at a time
    loop_second   the loop, then a second lap of every driver
    loop_laps     the loop, then ``laps.telemetry`` of every driver
    loop_all      the loop, then ``fetch_all_laps_telemetry()``

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_nm5_probe.py --child loop_R polars
"""

import json
import resource
import sys
import time


def child(flow: str) -> None:
    shape, _, rest = flow.rpartition("_")
    if rest in ("np", "pa"):
        __import__({"np": "numpy", "pa": "pyarrow"}[rest])
        shape, _, rest = shape.rpartition("_")
    out: dict = {}

    def step(name, fn):
        start = time.perf_counter()
        result = fn()
        out[name] = round((time.perf_counter() - start) * 1000, 2)
        return result

    import tif1

    session = step("get_session", lambda: tif1.get_session(2025, 4, rest, lib="polars"))
    step("load", session.load)
    laps = session.laps
    count = {"one": 1, "two": 2}.get(shape)
    drivers = session.drivers[:count]

    def loop() -> None:
        for number in drivers:
            lap = laps.pick_drivers(number).pick_fastest()
            if lap is not None:
                lap.get_car_data().add_distance()

    def walk() -> None:
        for _, lap in session.get_fastest_laps(by_driver=True).iterlaps():
            lap.get_car_data().add_distance()

    def index() -> None:
        own = laps.pick_drivers(drivers[0])
        for number in own["LapNumber"].to_list():
            next(own.pick_laps(number).iterlaps())[1].get_car_data()

    def second() -> None:
        for number in drivers:
            own = laps.pick_drivers(number)
            if own.height > 1:
                next(own.slice(1, 1).iterlaps())[1].get_car_data()

    access = {"walk": walk, "index": index}.get(shape, loop)
    step("access", access)
    step("again", access)
    if shape == "loop_second":
        step("then", second)
    elif shape == "loop_laps":
        step("then", lambda: [laps.pick_drivers(n).telemetry for n in drivers])
    elif shape == "loop_all":
        step("then", session.fetch_all_laps_telemetry)
    out["access_and_then"] = round(out["access"] + out.get("then", 0), 2)
    out["rss_mb"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
    print("@@" + json.dumps(out))


if __name__ == "__main__":
    child(sys.argv[2])

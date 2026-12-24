"""Nemea NM7: what reading ``session.event`` costs (fresh process, warm cache, offline).

Flows (child protocol of ``mycenae_ab.py --survey``: ``--child <flow> <lib>``):

- ``event``: ``get_session``, then ``session.event``, nothing else.
- ``title``: load, one driver's fastest lap with telemetry, then the chart title the
  tutorials print (``event['EventName']``, ``event.year``).
- ``no_event``: ``title`` without the event read, the floor of that flow.
- ``sweep``: ``session.event`` of the first eight races of 2025.

Usage, one tree (first and second call in ms):
    PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
        python tools/perf/nemea_nm7_event.py --child event polars
A/B: python tools/perf/mycenae_ab.py --survey tools/perf/nemea_nm7_event.py \
        --control-src ... --candidate-src ... --lib polars --flows event,title,sweep
"""

import argparse
import json
import sys
import time

WATCHED = ("pandas", "polars", "numpy", "pyarrow")


def child(flow: str, lib: str) -> None:
    """Run ``flow`` in this process and print its timings as one ``@@`` JSON line."""
    out: dict = {}
    start = time.perf_counter()

    def step(name, fn, calls=1):
        values, result = [], None
        for _ in range(calls):
            t = time.perf_counter()
            result = fn()
            values.append(round((time.perf_counter() - t) * 1000, 2))
        out[name] = values if calls > 1 else values[0]
        return result

    import tif1

    if flow == "sweep":
        sessions = [tif1.get_session(2025, r, "R", lib=lib) for r in range(1, 9)]
        step("events", lambda: [s.event["EventName"] for s in sessions], calls=2)
    else:
        s = step("get_session", lambda: tif1.get_session(2025, 4, "R", lib=lib))
        if flow == "event":
            step("event", lambda: s.event, calls=2)
        else:
            step("load", s.load)
            step(
                "telemetry",
                lambda: s.laps.pick_drivers("VER").pick_fastest().get_car_data().add_distance(),
            )
            if flow == "title":
                step("title", lambda: f"{s.event['EventName']} {s.event.year} {s.name}", calls=2)
    out["total"] = round((time.perf_counter() - start) * 1000, 1)
    out["mods"] = [m for m in WATCHED if m in sys.modules]
    print("@@" + json.dumps(out))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--child", nargs=2, metavar=("FLOW", "LIB"), required=True)
    child(*parser.parse_args().child)

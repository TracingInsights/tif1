"""Nemea NM10: the lookahead's fastest laps against ``pick_fastest()``, on cached sessions.

``core._personal_best_laps`` predicts the lap that ``laps.pick_drivers(d).pick_fastest()`` returns.
Prints OK or the drivers that differ, the number of drivers and the time of the prediction, for the
2025 sessions that ``mycenae_prime.py`` caches.

Usage: TIF1_CACHE_DIR=<primed cache> TIF1_OFFLINE_MODE=true PYTHONPATH=src \
    python tools/perf/nemea_nm10_laps.py pandas|polars
"""

import sys
import time

import tif1
from tif1 import core

SESSIONS = ((4, "Race"), (4, "Qualifying"), (4, "Practice 2"), (2, "Sprint"))


def main(lib: str) -> None:
    for number, kind in SESSIONS + tuple((r, "Race") for r in (1, 2, 3, 5, 6, 7, 8)):
        session = tif1.get_session(2025, number, kind, lib=lib)
        session.load(telemetry=False)
        start = time.perf_counter()
        got = core._personal_best_laps(session.laps, lib)
        ms = (time.perf_counter() - start) * 1000
        want = {}
        for code in dict.fromkeys(list(session.laps["Driver"])):
            lap = session.laps.pick_drivers(code).pick_fastest()
            if lap is not None:
                want[code] = int(lap["LapNumber"])
        differ = {c: (got.get(c), want.get(c)) for c in {*got, *want} if got.get(c) != want.get(c)}
        print(lib, number, kind, differ or "OK", len(want), f"{ms:.2f} ms", flush=True)


if __name__ == "__main__":
    main(sys.argv[1])

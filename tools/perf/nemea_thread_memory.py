"""Memory of repeated sessions read by eight threads, with a fixed number of rounds.

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_thread_memory.py <one|all> <rounds> [collect]

``one``: the threads share the laps of VER; ``all``: each reads the fastest lap of every driver. ``collect``
runs ``gc.collect()`` after each round, so what is left is held and not only uncollected. Prints the RSS in MB
after every round, the peak and the number of failed reads. A run can take gigabytes: start one at a time.
"""

import gc
import random
import resource
import sys
import threading

import tif1
from tif1.cache import clear_lap_cache


def rss() -> int:
    with open("/proc/self/statm", encoding="utf-8") as statm:
        return int(statm.read().split()[1]) * resource.getpagesize() >> 20


def main() -> None:
    kind, rounds, collect = sys.argv[1], int(sys.argv[2]), len(sys.argv) > 3
    sys.setswitchinterval(1e-5)
    sizes, errors = [], []
    for _ in range(rounds):
        clear_lap_cache()
        s = tif1.get_session(2025, 4, "R")
        s.load()
        if kind == "one":
            laps = [row[1] for row in s.laps.pick_drivers("VER").iterlaps()]
            plans = [laps[i::8] for i in range(8)]
        else:
            best = [s.laps.pick_drivers(d).pick_fastest() for d in s.drivers]
            best = [lap for lap in best if lap is not None]
            plans = [random.Random(i).sample(best, len(best)) for i in range(8)]
        barrier = threading.Barrier(8)

        def read(plan, barrier=barrier):
            barrier.wait()
            for lap in plan:
                try:
                    _ = lap.telemetry
                except RuntimeError as e:
                    errors.append(str(e))

        threads = [threading.Thread(target=read, args=(plan,)) for plan in plans]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        if collect:
            del s, plans, threads, thread, read
            best = laps = None
            gc.collect()
        sizes.append(rss())
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss >> 10
    print(kind, "collect" if collect else "-", "rss", sizes, "peak", peak, "errors", len(errors))


if __name__ == "__main__":
    main()

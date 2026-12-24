"""Does a polars resample give the same last digits each time in one process?

    PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true python tools/perf/nemea_resample_noise.py [runs]

Resamples the fastest laps of two drivers in one frame (the query plan answers, not the eager resampler),
with other threads busy, and prints how many different answers came out and the largest relative
difference. Written for a difference that ``nemea_sequences.py`` reported between two trees (seed 300155).
"""

import sys
import threading

import numpy as np
import polars as pl

import tif1

runs = int(sys.argv[1]) if len(sys.argv) > 1 else 300
session = tif1.get_session(2025, "Bahrain Grand Prix", "Qualifying", lib="polars")
session.load()
frame = session.get_fastest_laps_tels(drivers=["NOR", "ANT"])
stop = threading.Event()


def busy() -> None:
    data = pl.DataFrame({"a": np.random.default_rng(0).random(200_000)})
    while not stop.is_set():
        data.sort("a")


threads = [threading.Thread(target=busy, daemon=True) for _ in range(3)]
for thread in threads:
    thread.start()
columns = ["DistanceToDriverAhead", "Speed", "Distance", "RelativeDistance", "Y"]
answers = [
    frame.resample_channels(rule="500ms").select(pl.col(columns).cast(pl.Float64)).to_numpy()
    for _ in range(runs)
]
stop.set()
distinct = {answer.tobytes() for answer in answers}
first = answers[0]
scale = np.where(first == 0, 1, np.abs(first))
largest = max(float(np.nanmax(np.abs(answer - first) / scale)) for answer in answers)
print(
    f"{tif1.__file__}: {runs} runs, {len(distinct)} different answers, largest relative {largest:.1e}"
)

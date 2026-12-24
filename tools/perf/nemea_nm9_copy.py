"""What a run of laps costs as a boolean take, a slice and a copied slice (Nemea NM9).

    python tools/perf/nemea_nm9_copy.py

Prints the median over 40 rounds of the 20 drivers of the 2025 Bahrain race in ms, and the same for the
whole loop ``pick_drivers(d).pick_fastest()``. Set PYTHONPATH to the tree to measure.
"""

import statistics
import time

import tif1

session = tif1.get_session(2025, "Bahrain", "Race")
laps = session.laps
drivers = list(session.drivers)
codes = laps["Driver"].to_numpy()
masks = [codes == code for code in dict.fromkeys(codes)]
runs = [slice(int(m.argmax()), int(m.argmax() + m.sum())) for m in masks]
WAYS = {
    "take": lambda: [laps[m] for m in masks],
    "slice": lambda: [laps.iloc[r] for r in runs],
    "slice + copy": lambda: [laps.iloc[r].copy() for r in runs],
    "loop, car numbers": lambda: [laps.pick_drivers(d).pick_fastest() for d in drivers],
}
times: dict[str, list[float]] = {name: [] for name in WAYS}
for _ in range(40):
    for name, way in WAYS.items():
        start = time.perf_counter()
        way()
        times[name].append((time.perf_counter() - start) * 1e3)
print(tif1.__file__, len(masks), "drivers", len(laps), "laps")
for name, values in times.items():
    print(f"{name:20} {statistics.median(values):7.2f} ms")

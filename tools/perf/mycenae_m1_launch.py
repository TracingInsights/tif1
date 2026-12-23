"""Fresh-process probe of ``plot_race_launch_ratings`` (Mycenae M1).

Usage (offline, on a primed cache; PYTHONPATH picks the tree):
    python tools/perf/mycenae_m1_launch.py --profile [--session Q] [--style light]
"""

import argparse
import cProfile
import pstats
import time


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--session", default="R")
    p.add_argument("--style", default="dark")
    p.add_argument("--profile", action="store_true")
    a = p.parse_args()
    import matplotlib as mpl

    mpl.use("Agg")
    import tif1
    from tif1 import charts

    tif1.get_session(2025, 4, a.session).load()

    def call():
        return charts.plot_race_launch_ratings(2025, 4, a.session, color_scheme=a.style)

    for i in range(2):
        prof = cProfile.Profile() if a.profile else None
        start = time.perf_counter()
        fig, _ = prof.runcall(call) if prof else call()
        print(f"call {i + 1}: {(time.perf_counter() - start) * 1000:.0f} ms")
        if prof:
            pstats.Stats(prof).sort_stats("cumulative").print_stats(45)
        start = time.perf_counter()
        fig.canvas.draw()
        print(f"draw: {(time.perf_counter() - start) * 1000:.0f} ms, canvas {fig.bbox.size}")


if __name__ == "__main__":
    main()

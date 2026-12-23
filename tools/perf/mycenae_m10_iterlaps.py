"""Mycenae M10: where ``Laps.iterlaps()`` spends its time, on either backend.

Prints JSON: medians (ms) over ``--reps`` repetitions of each stage on the 2025
Bahrain race laps, with the cyclic GC on and off, plus the first full loop of
the process. Run it offline on a primed cache, once per tree (PYTHONPATH picks
the tree), through tools/perf/heavy.py:

    python tools/perf/mycenae_m10_iterlaps.py --lib polars [--reps 15] [--profile]

``--profile`` adds a cProfile of ten loops (its per-call overhead inflates the
small functions: use it for the ranking, not for times).
"""

import argparse
import cProfile
import gc
import json
import pstats
import statistics
import time


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lib", default="polars", choices=["pandas", "polars"])
    parser.add_argument("--reps", type=int, default=15)
    parser.add_argument("--profile", action="store_true")
    args = parser.parse_args()

    import tif1

    session = tif1.get_session(2025, 4, "R", lib=args.lib)
    session.load()
    laps = session.laps

    def loop():
        for _ in laps.iterlaps():
            pass

    def loop_values():
        for _, lap in laps.iterlaps():
            _ = lap["Driver"], lap["LapTime"], lap["Compound"]

    def loop_held():
        return list(laps.iterlaps())

    stages = {"loop": loop, "loop_values": loop_values, "loop_held": loop_held}
    if args.lib == "polars":
        stages["loop_frame"] = lambda: [lap.frame for _, lap in laps.iterlaps()]
        stages["rows_named"] = lambda: laps.rows(named=True)
        stages["rows_tuples"] = laps.rows
        stages["slices"] = lambda: [laps.slice(i, 1) for i in range(laps.height)]
        stages["columns_to_list"] = lambda: [s.to_list() for s in laps.get_columns()]
    else:
        from tif1.models import _lap_from_row, _object_row_placement

        values = laps.to_numpy(dtype=object)
        placement = _object_row_placement(laps)
        columns, session_ = laps.columns, laps.session
        stages["to_numpy_object"] = lambda: laps.to_numpy(dtype=object)
        stages["laps_from_rows"] = lambda: [
            _lap_from_row(values[i].copy(), columns, i, session_, placement)
            for i in range(len(laps))
        ]
        stages["row_copies"] = lambda: [values[i].copy() for i in range(len(laps))]
        stages["index_reads"] = lambda: [laps.index[i] for i in range(len(laps))]

    start = time.perf_counter()
    loop()
    out: dict = {"lib": args.lib, "laps": len(laps), "columns": len(laps.columns)}
    out["first_loop"] = round((time.perf_counter() - start) * 1000, 2)
    for label, collecting in (("gc_on", True), ("gc_off", False)):
        table = {}
        for name, stage in stages.items():
            times = []
            for _ in range(args.reps):
                gc.collect()
                if not collecting:
                    gc.disable()
                start = time.perf_counter()
                result = stage()
                times.append((time.perf_counter() - start) * 1000)
                gc.enable()
                del result
            table[name] = [round(statistics.median(times), 2), round(min(times), 2)]
        out[label] = table
    print(json.dumps(out, indent=1))
    if args.profile:
        profiler = cProfile.Profile()
        profiler.enable()
        for _ in range(10):
            loop()
        profiler.disable()
        pstats.Stats(profiler).sort_stats("tottime").print_stats(18)


if __name__ == "__main__":
    main()

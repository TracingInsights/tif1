"""Nemea NM3: what the first ``.telemetry`` of a driver costs after its row is decompressed.

For each of the first drivers of the 2025 Bahrain race: the decode, the gather (one layout
group or several joined ones) and the join, best of N in one process, plus the part of the
gather spent on the object columns. In-process numbers: page faults of a fresh process are
only in the ``first`` column.

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_nm3_gather.py [--drivers 6] [--repeat 7]
"""

import argparse
import time


def _best(fn, repeat):
    spent = []
    for _ in range(repeat):
        start = time.perf_counter()
        fn()
        spent.append((time.perf_counter() - start) * 1000)
    return spent[0], min(spent)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--drivers", type=int, default=6)
    parser.add_argument("--repeat", type=int, default=7)
    args = parser.parse_args()

    import numpy as np

    import tif1
    from tif1.cache import get_cache
    from tif1.core_utils.frame_codec import DriverFrameSource
    from tif1.models import Telemetry, _first_lap_start_ns, _join_lap_telemetry

    session = tif1.get_session(2025, 4, "R", lib="pandas")
    session.load()
    names = session.drivers[: args.drivers]
    codes = [session.laps.pick_drivers(d)["Driver"].iloc[0] for d in names]
    raws = get_cache().get_telemetry_frame_rows(session.year, session.gp, session.session, codes)
    total = np.zeros(4)
    for code in codes:
        rows = session.laps.pick_driver(code)
        laps = [int(n) for n in rows["LapNumber"]]
        raw = bytes(raws[code])
        source = DriverFrameSource(raw, Telemetry)
        groups = len({source._where[lap][0] for lap in laps})
        first_decode, decode = _best(lambda raw=raw: DriverFrameSource(raw, Telemetry), args.repeat)
        first_gather, gather = _best(
            lambda source=source, laps=laps: source.merged(laps, drop_repeats=True), args.repeat
        )
        frame = source.merged(laps, drop_repeats=True)
        start_ns = _first_lap_start_ns(rows)
        _, join = _best(
            lambda frame=frame, start_ns=start_ns: _join_lap_telemetry(frame, start_ns), args.repeat
        )
        objects = [(i, p[2]) for g in source._groups for i, p in enumerate(g[3]) if p[0] == "np"]
        objects = [values for _i, values in objects if values.dtype == object]
        _, copies = _best(
            lambda objects=objects: [np.concatenate([o, o[:, :0]], axis=1) for o in objects],
            args.repeat,
        )
        total += (decode, gather, join, copies)
        print(
            f"{code}: {len(frame)} rows, {groups} groups; decode {first_decode:.2f} / {decode:.2f}, "
            f"gather {first_gather:.2f} / {gather:.2f} (object blocks "
            f"{sum(o.shape[0] for o in objects)} rows, copy {copies:.2f}), join {join:.2f} ms"
        )
    print(
        "sum of best: decode {:.1f}, gather {:.1f}, join {:.1f}, object copy {:.1f}".format(*total)
    )


if __name__ == "__main__":
    main()

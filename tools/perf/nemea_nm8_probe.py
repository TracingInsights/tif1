"""Where the time of ``to_pandas()`` on a polars session goes (Nemea NM8).

    first ARM [KIND]   the first conversion of a process, split into its parts.
                       ARM: threads | serial | serial_promoted. KIND: laps | tel | results
    sizes              threaded against serial conversion of growing telemetry frames
    --child KIND polars   one fresh-process flow for ``mycenae_ab.py --survey``: load,
                       first and second ``to_pandas()`` (KIND laps | tel | results | drivers:
                       the laps of each driver in a loop)
    back               polars -> pandas (Arrow dtypes) and pandas -> polars helpers

Run it warm and offline: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... \
    python tools/perf/nemea_nm8_probe.py first serial laps
"""

import json
import resource
import statistics
import sys
import time
from pathlib import Path

import tif1

now = time.perf_counter


def stalls() -> int:
    for line in Path("/proc/vmstat").read_text(encoding="utf-8").splitlines():
        if line.startswith("compact_stall"):
            return int(line.split()[1])
    return 0


def load(kind: str):
    session = tif1.get_session(2025, 4, "R", lib="polars")
    session.load(telemetry=False)
    if kind == "laps":
        return session.laps
    if kind == "tel":
        return session.laps.pick_drivers("VER").pick_fastest().get_telemetry()
    if kind == "all":
        import polars as pl

        tels = session.fetch_all_laps_telemetry()
        return pl.concat([pl.DataFrame._from_pydf(f._df) for f in tels.values()], how="diagonal")
    return session.results


def first(arm: str, kind: str) -> None:
    import polars as pl

    frame = pl.DataFrame._from_pydf(load(kind)._df)
    out: dict = {"arm": arm, "kind": kind, "stalls": -stalls()}
    begin = last = now()

    def mark(name: str) -> None:
        nonlocal last
        out[name] = round((now() - last) * 1000, 2)
        last = now()

    if arm == "serial_promoted":
        from tif1.core_utils.lazy_import import import_promoted

        import_promoted("pandas")
    else:
        import pandas as pd  # noqa: F401
    mark("pandas")
    import pyarrow as pa

    mark("pyarrow")
    batches = frame._df.to_pandas()
    mark("export")
    table = pa.Table.from_batches(batches)
    mark("from_batches")
    table.to_pandas(date_as_object=False, use_threads=arm == "threads")
    mark("table_first")
    out["total"] = round((now() - begin) * 1000, 2)
    last = now()
    table.to_pandas(date_as_object=False, use_threads=arm == "threads")
    mark("table_second")
    out["stalls"] += stalls()
    print(json.dumps(out))


def spread(values: list) -> str:
    values = sorted(values)
    return f"{statistics.median(values):8.2f} (min {values[0]:.2f} max {values[-1]:.2f})"


def sizes() -> None:
    import polars as pl

    whole = pl.DataFrame._from_pydf(load("all")._df)
    whole.head(10).to_pandas()
    for rows in (700, 5_000, 20_000, 50_000, 100_000, 200_000, 400_000, whole.height):
        part = whole.head(rows)
        took: dict = {True: [], False: []}
        for i in range(12):
            for threads in (True, False) if i % 2 else (False, True):
                t = now()
                part.to_pandas(use_threads=threads)
                took[threads].append((now() - t) * 1000)
        print(
            f"{part.height:7} x {part.width}  threads {spread(took[True])}  serial {spread(took[False])}"
        )


def back() -> None:
    import polars as pl

    from tif1.core_utils.backend_conversion import pandas_to_polars, polars_to_pandas

    for kind in ("laps", "tel", "results"):
        frame = pl.DataFrame._from_pydf(load(kind)._df)
        native = frame.to_pandas(use_threads=False)
        for name, fn in (
            ("polars_to_pandas", lambda f=frame: polars_to_pandas(f)),
            (
                "same, serial",
                lambda f=frame: f.to_pandas(use_pyarrow_extension_array=True, use_threads=False),
            ),
            ("pandas_to_polars", lambda n=native: pandas_to_polars(n)),
        ):
            took = []
            for _ in range(12):
                t = now()
                fn()
                took.append((now() - t) * 1000)
            print(f"{kind:8}{name:18} first {took[0]:.2f} later {spread(took[1:])}")


def child(kind: str) -> None:
    start = now()
    out: dict = {}
    if kind == "drivers":
        laps = load("laps")
        frames = [laps.pick_drivers(d) for d in laps["Driver"].unique(maintain_order=True)]
    else:
        frames = [load(kind)]
    out["load"] = round((now() - start) * 1000, 1)
    took = []
    for _ in range(2):
        t = now()
        for frame in frames:
            frame.to_pandas()
        took.append(round((now() - t) * 1000, 1))
    out["to_pandas"] = took
    out["total"] = round((now() - start) * 1000, 1)
    out["rss_mb"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
    print("@@" + json.dumps(out))


if __name__ == "__main__":
    mode, *rest = sys.argv[1:] or ["sizes"]
    if mode == "--child":
        child(rest[0])
    elif mode == "first":
        first(rest[0], rest[1] if len(rest) > 1 else "laps")
    else:
        {"sizes": sizes, "back": back}[mode]()

"""Paros P10: memory of a loop that loads the same sessions with telemetry again and again.

What it does: loads 2025 Bahrain race and qualifying in turn (`--iters` sessions), reads every
driver's telemetry with `pick_drivers(d).get_telemetry()`, drops the session, and prints per
iteration: RSS, the `Session` objects still alive, the polars frames and Series alive and their
`estimated_size()`, and the pandas frames alive. A growing count of live sessions or frames is a
reference leak; a growing RSS with flat counts is memory the allocator keeps. `--variant` changes
what happens between iterations: `plain`, `gc` (`gc.collect()`), `clear` (`tif1.cache.clear_lap_cache()`
and `gc.collect()`), `close` (also `tif1.cache.get_cache().close()`). At the end it waits
`--settle` seconds and allocates a little, so that a jemalloc decay can return pages.

How to run (sandbox, warm cache with telemetry of both sessions):

    PYTHONPATH=src TIF1_CACHE_DIR=<warm cache> TIF1_OFFLINE_MODE=true \
        python tools/perf/paros_p10_loop_memory.py --lib polars --iters 10 --variant plain

Pitfalls: the scan of `gc.get_objects()` costs time and keeps nothing alive itself (it only counts).
Frames that share buffers are counted twice in `estimated_size()`. RSS includes the page cache of
the SQLite mapping (`mmap` is on), which grows once per session read and is shared, not leaked.
"""

import argparse
import gc
import json
import os
import sys
import time
import weakref


def rss_mb() -> int:
    with open("/proc/self/statm", encoding="utf-8") as fh:
        return int(fh.read().split()[1]) * os.sysconf("SC_PAGE_SIZE") // 2**20


def census() -> dict:
    sessions = frames = series = pandas_frames = 0
    size = 0
    pl = sys.modules.get("polars")
    pd = sys.modules.get("pandas")
    for obj in gc.get_objects():
        name = type(obj).__name__
        if name == "Session" and type(obj).__module__ == "tif1.core":
            sessions += 1
        elif pl is not None and isinstance(obj, pl.DataFrame):
            frames += 1
            try:
                size += obj.estimated_size()
            except Exception:
                pass
        elif pl is not None and isinstance(obj, pl.Series):
            series += 1
            try:
                size += obj.estimated_size()
            except Exception:
                pass
        elif pd is not None and isinstance(obj, pd.DataFrame):
            pandas_frames += 1
    return {
        "sessions": sessions,
        "pl_frames": frames,
        "pl_series": series,
        "pl_mb": size // 2**20,
        "pd_frames": pandas_frames,
    }


def _describe(obj, session) -> str:
    """What ``obj`` is and how it refers to ``session`` (an attribute name or a key)."""
    if isinstance(obj, dict):
        keys = [k for k, v in obj.items() if v is session][:3]
        owners = [
            f"{type(o).__module__}.{type(o).__name__}"
            for o in gc.get_referrers(obj)
            if getattr(o, "__dict__", None) is obj
        ][:3]
        return f"dict keys={keys} owner={owners or 'not an instance dict'}"
    if isinstance(obj, (list, tuple, set)):
        return f"{type(obj).__name__} of {len(obj)}"
    slots = [s for s in getattr(type(obj), "__slots__", ()) if getattr(obj, s, None) is session]
    return f"{type(obj).__module__}.{type(obj).__name__} slots={slots}"


def holders(lib: str, no_telemetry: bool) -> None:
    """Load one race, drop it, and print every object that still refers to it."""
    import tif1

    s = tif1.get_session(2025, 4, "R", lib=lib)
    s.load()
    if not no_telemetry:
        for d in s.drivers:
            s.laps.pick_drivers(d).get_telemetry()
    ref = weakref.ref(s)
    del s
    session = ref()
    print("alive after del:", session is not None, flush=True)
    if session is None:
        return
    frame = sys._getframe()
    for obj in gc.get_referrers(session):
        if obj is frame:
            continue
        print(" ", _describe(obj, session), flush=True)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--lib", default="polars")
    p.add_argument("--iters", type=int, default=10)
    p.add_argument("--variant", default="plain", choices=["plain", "gc", "clear", "close"])
    p.add_argument("--settle", type=float, default=0.0)
    p.add_argument("--no-telemetry", action="store_true")
    p.add_argument("--holders", action="store_true", help="print who refers to a dropped session")
    a = p.parse_args()

    import tif1

    if a.holders:
        holders(a.lib, a.no_telemetry)
        return

    refs = []
    for i in range(a.iters):
        t = time.perf_counter()
        s = tif1.get_session(2025, 4, "R" if i % 2 == 0 else "Q", lib=a.lib)
        s.load()
        n = len(s.laps)
        laps = None
        if not a.no_telemetry:
            for d in s.drivers:
                laps = s.laps.pick_drivers(d)
                if len(laps):
                    n += len(laps.get_telemetry())
        refs.append(weakref.ref(s))
        del s, laps
        if a.variant in ("gc", "clear", "close"):
            gc.collect()
        if a.variant in ("clear", "close"):
            from tif1 import cache

            cache.clear_lap_cache()
            gc.collect()
        if a.variant == "close":
            from tif1 import cache

            cache.get_cache().close()
        row = {"i": i, "ms": round((time.perf_counter() - t) * 1000), "rss": rss_mb(), "rows": n}
        row.update(census())
        row["sessions_alive_by_ref"] = sum(r() is not None for r in refs)
        print(json.dumps(row), flush=True)
    gc.collect()
    end = {"after_gc_rss": rss_mb(), **census()}
    if a.settle:
        time.sleep(a.settle)
        junk = [bytearray(1 << 20) for _ in range(8)]
        del junk
        end["after_settle_rss"] = rss_mb()
    if "polars" in sys.modules:
        import polars as pl

        end["polars_threads"] = pl.thread_pool_size()
    print(json.dumps(end), flush=True)
    # who holds the last session, if any is alive
    alive = [r() for r in refs if r() is not None]
    if alive:
        referrers = gc.get_referrers(alive[0])
        print("holders:", [type(h).__name__ for h in referrers][:10], flush=True)
        for h in referrers[:5]:
            if isinstance(h, dict):
                keys = [k for k, v in h.items() if v is alive[0]][:3]
                owners = [type(o).__name__ for o in gc.get_referrers(h)][:5]
                print("  dict keys", keys, "owned by", owners, flush=True)


if __name__ == "__main__":
    main()

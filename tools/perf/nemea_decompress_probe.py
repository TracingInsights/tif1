"""Time one pandas driver row's lz4 decompression into different buffers, with /proc/vmstat deltas.

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... python tools/perf/nemea_decompress_probe.py
"""

import mmap
import os
import sqlite3
import statistics
import time
from pathlib import Path

import pyarrow as pa
import tif1_native

from tif1 import cache as tif1_cache
from tif1.core_utils import frame_narrow

KEYS = ("compact_stall", "thp_fault_alloc", "thp_fault_fallback", "pgfault", "allocstall_normal")


def vm() -> dict:
    d = dict(x.split() for x in Path("/proc/vmstat").read_text(encoding="utf-8").splitlines())
    return {k: int(d.get(k, 0)) for k in KEYS}


def main() -> None:
    db = next(Path(os.environ["TIF1_CACHE_DIR"]).glob("*.sqlite"))
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    rows = [r[0] for r in con.execute("select frame from telemetry_frames_drv limit 20")]
    frames, sizes = [], []
    for row in rows:
        plan, inner = frame_narrow.split_row(row)
        frames.append(bytes(inner))
        sizes.append(plan[0])
    print(
        len(rows),
        "rows,",
        sum(map(len, rows)) // 1024,
        "KB stored, sizes MB",
        [round(x / 1e6, 1) for x in sizes[:6]],
    )
    codec = pa.Codec("lz4")
    reused = bytearray(max(sizes) + 4096)

    def huge(f, n):
        size = (n + (2 << 20)) & ~((2 << 20) - 1)
        m = mmap.mmap(-1, size, flags=mmap.MAP_PRIVATE | mmap.MAP_ANONYMOUS)
        m.madvise(mmap.MADV_HUGEPAGE)
        tif1_native.lz4_frame_decompress_into(f, memoryview(m)[:n])
        return m

    def small(f, n):
        m = mmap.mmap(-1, n, flags=mmap.MAP_PRIVATE | mmap.MAP_ANONYMOUS)
        m.madvise(mmap.MADV_NOHUGEPAGE)
        tif1_native.lz4_frame_decompress_into(f, memoryview(m)[:n])
        return m

    def tif1_row(f, n):
        return codec.decompress(f, n, memory_pool=tif1_cache._pa_system_pool())

    arms = {
        "tif1": tif1_row,
        "huge": huge,
        "nohuge": small,
        "reused": lambda f, n: tif1_native.lz4_frame_decompress_into(f, memoryview(reused)[:n]),
        "bytearray": lambda f, n: tif1_native.lz4_frame_decompress_into(f, bytearray(n)),
        "pyarrow": lambda f, n: codec.decompress(f, n),
    }
    for keep in (False, True):
        for name, fn in arms.items():
            times, held, before = [], [], vm()
            for _ in range(3):
                for f, n in zip(frames, sizes, strict=True):
                    t = time.perf_counter()
                    r = fn(f, n)
                    times.append((time.perf_counter() - t) * 1000)
                    if keep:
                        held.append(r)
                    del r
                held.clear()
            after = vm()
            print(
                f"keep={keep} {name:10} median {statistics.median(times):6.2f} max {max(times):6.2f} ms ",
                {k: after[k] - before[k] for k in KEYS},
            )


if __name__ == "__main__":
    main()

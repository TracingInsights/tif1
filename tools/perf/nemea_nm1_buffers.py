"""NM1: which output buffer should a pandas driver row be decompressed into?

Reads the 20 race rows once, then decompresses and widens them into one kind of buffer per
fresh process, on the calling thread or on N threads, with every result kept alive (as a
session keeps its driver rows). Prints wall, page faults and system time per arm (medians over
interleaved rounds) and the /proc/vmstat huge-page counters. ``free2m`` is the number of free
2 MB blocks at the start of a run (/proc/buddyinfo).

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_nm1_buffers.py [--rounds 5] [--threads 1,4] [--arms a,b]
"""

import argparse
import ctypes
import json
import mmap
import os
import resource
import sqlite3
import statistics
import subprocess
import sys
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

HUGE = 2 << 20
ANON = mmap.MAP_PRIVATE | mmap.MAP_ANONYMOUS
MADV_POPULATE_WRITE = 23
ARMS = (
    "huge",
    "nohuge",
    "plain",
    "populate",
    "madv_populate",
    "pyarrow",
    "pyarrow_default",  # pyarrow's default (mimalloc) pool, which tif1 does not use
    "bytearray",
    "reused",  # one pre-faulted buffer for every row: the floor of any buffer, not usable
    "tif1",
)


def vm() -> dict:
    d = dict(x.split() for x in Path("/proc/vmstat").read_text(encoding="utf-8").splitlines())
    return {k: int(d.get(k, 0)) for k in ("compact_stall", "thp_fault_alloc", "thp_fault_fallback")}


def free_huge_blocks() -> int:
    total = 0
    for line in Path("/proc/buddyinfo").read_text(encoding="utf-8").splitlines():
        if line.split()[3] == "DMA":  # reserved for old devices: no process gets it
            continue
        for order, count in enumerate(line.split()[4:]):
            if order >= 9:
                total += int(count) << (order - 9)
    return total


def child(arm: str, threads: int) -> None:
    import pyarrow as pa
    import tif1_native

    from tif1 import cache as tif1_cache
    from tif1.core_utils import frame_narrow

    db = next(Path(os.environ["TIF1_CACHE_DIR"]).glob("*.sqlite"))
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    rows = [r[0] for r in con.execute("select frame from telemetry_frames_drv limit 20")]
    codec, pool = pa.Codec("lz4"), pa.system_memory_pool()
    if arm == "pyarrow_default":
        pool = pa.default_memory_pool()
    warm = bytearray(b"\x01") * (8 << 20 if arm == "reused" else 1)
    libc = ctypes.CDLL(None, use_errno=True)
    libc.madvise.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]

    def mapped(n: int, advice: int | None, flags: int = 0) -> memoryview:
        m = mmap.mmap(-1, n, flags=ANON | flags)
        if advice is not None:
            m.madvise(advice)
        return memoryview(m)

    def huge(n: int) -> memoryview:
        # tif1's buffer before NM1: a 2 MB aligned span of an over-sized mapping.
        span = -(-n // HUGE) * HUGE
        m = mmap.mmap(-1, span + HUGE, flags=ANON)
        offset = -ctypes.addressof(ctypes.c_char.from_buffer(m)) % HUGE
        m.madvise(mmap.MADV_HUGEPAGE, offset, span)
        return memoryview(m)[offset : offset + n]

    def madv_populate(n: int) -> memoryview:
        view = mapped(n, None)
        address = ctypes.addressof(ctypes.c_char.from_buffer(view))
        libc.madvise(address, (n + 4095) & ~4095, MADV_POPULATE_WRITE)
        return view

    makers: dict[str, Callable[[int], Any]] = {
        "huge": huge,
        "nohuge": lambda n: mapped(n, mmap.MADV_NOHUGEPAGE),
        "plain": lambda n: mapped(n, None),
        "populate": lambda n: mapped(n, None, mmap.MAP_POPULATE),
        "madv_populate": madv_populate,
        "bytearray": bytearray,
        "reused": lambda n: memoryview(warm)[:n],
    }

    def one(row: bytes) -> Any:
        if arm == "tif1":
            return tif1_cache._expand_narrow_row(row, codec)
        plan, inner = frame_narrow.split_row(row)
        if arm.startswith("pyarrow"):
            buffer = codec.decompress(inner, decompressed_size=plan[0], memory_pool=pool)
        else:
            buffer = makers[arm](plan[0])
            tif1_native.lz4_frame_decompress_into(inner, buffer)
        frame_narrow.expand(plan, buffer)
        return buffer

    free, before, use = free_huge_blocks(), vm(), resource.getrusage(resource.RUSAGE_SELF)
    start = time.perf_counter()
    if threads == 1:
        held = [one(r) for r in rows[:1]]
        first = time.perf_counter() - start
        held += [one(r) for r in rows[1:]]
    else:
        with ThreadPoolExecutor(threads) as executor:
            held = list(executor.map(one, rows))
        first = 0.0
    wall = time.perf_counter() - start
    after, done = vm(), resource.getrusage(resource.RUSAGE_SELF)
    print(
        json.dumps(
            {
                "wall": wall * 1000,
                "first": first * 1000,
                "faults": done.ru_minflt - use.ru_minflt,
                "sys": (done.ru_stime - use.ru_stime) * 1000,
                "user": (done.ru_utime - use.ru_utime) * 1000,
                "free2m": free,
                **{k: after[k] - before[k] for k in before},
                "rows": len(held),
            }
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--child", nargs=2)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--threads", default="1,4")
    parser.add_argument("--arms", default=",".join(ARMS))
    args = parser.parse_args()
    if args.child:
        child(args.child[0], int(args.child[1]))
        return
    for threads in args.threads.split(","):
        runs: dict[str, list[dict]] = {arm: [] for arm in args.arms.split(",")}
        for i in range(args.rounds):
            arms = list(runs)
            for arm in arms if i % 2 == 0 else reversed(arms):
                cmd = [sys.executable, __file__, "--child", arm, threads]
                out = subprocess.run(cmd, capture_output=True, text=True, check=True).stdout
                runs[arm].append(json.loads(out))
        print(f"== {threads} thread(s), 20 rows, medians of {args.rounds} (wall also min/max)")
        for arm, records in runs.items():
            walls = [r["wall"] for r in records]
            med = {k: round(statistics.median(r[k] for r in records), 1) for k in records[0]}
            print(f"  {arm:14} [{min(walls):6.1f} {max(walls):6.1f}] {med}", flush=True)


if __name__ == "__main__":
    main()

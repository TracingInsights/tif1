"""FL1: ways to close the gaps of a decoded row in place (one process, ms per race row).

The kept stretches of every lap move down by one sample per lap boundary. Prints the median over the
20 rows of the 2025 Bahrain race, each on a fresh decode, for four ways that give the same arrays.

    TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true python tools/perf/nemea_fl1_gather.py
"""

import statistics
import time
from itertools import pairwise

import numpy as np

import tif1
from tif1 import cache
from tif1.core_utils import frame_codec


def block(values, spans):
    """The whole block at once: numpy copies each overlapping 2-D stretch first."""
    begin = end = spans[0][0]
    for start, stop in spans:
        if start != end:
            values[..., end : end + stop - start] = values[..., start:stop]
        end += stop - start
    return values[..., begin:end]


def rows(values, spans):
    """Column by column: a 1-D overlapping copy needs no temporary."""
    if values.ndim == 1:
        return block(values, spans)
    for row in values:
        block(row, spans)
    return values[..., spans[0][0] : spans[0][0] + sum(b - a for a, b in spans)]


def views(values, spans):
    """Column by column with memoryview slices (one memmove each)."""
    size = values.itemsize
    begin = spans[0][0]
    moves = []
    end = begin
    for start, stop in spans:
        if start != end:
            to = slice(end * size, (end + stop - start) * size)
            moves.append((to, slice(start * size, stop * size)))
        end += stop - start
    for row in values.reshape(-1, values.shape[-1]):
        view = memoryview(row.view(np.uint8))
        for to, source in moves:
            view[to] = view[source]
    return values[..., begin:end]


def scratch(values, spans):
    """Column by column through one reused buffer."""
    begin = spans[0][0]
    n = sum(b - a for a, b in spans)
    buffer = np.empty(n, dtype=values.dtype)
    for row in values.reshape(-1, values.shape[-1]):
        np.concatenate([row[a:b] for a, b in spans], out=buffer)
        row[begin : begin + n] = buffer
    return values[..., begin : begin + n]


def main() -> None:
    session = tif1.get_session(2025, 4, "R", lib="pandas")
    store = cache.get_cache()
    blobs = store.conn.execute(
        f"SELECT driver, frame FROM {cache._PANDAS_DRIVER_TABLE} WHERE year=? AND gp=? AND session=?",
        (session.year, session.gp, session.session),
    ).fetchall()
    times: dict[str, list[float]] = {}
    for blob in blobs:
        reference = None
        for way in (block, rows, views, scratch):
            _driver, raw = cache._decompress_row(blob, cache._pa_lz4_codec())
            source = frame_codec.DriverFrameSource(raw)
            arrays, spans = [], []
            for _columns, _laps, offsets, parts in source._groups[:1]:
                spans = [(a + (i > 0), b) for i, (a, b) in enumerate(pairwise(offsets))]
                for part in parts:
                    if part[0] in ("np", "Int64"):
                        arrays += [a for a in part[2:4] if isinstance(a, np.ndarray)]
            arrays = [a for a in arrays if a.dtype != object]
            start = time.perf_counter()
            moved = [way(a, spans) for a in arrays]
            times.setdefault(way.__name__, []).append((time.perf_counter() - start) * 1000)
            if reference is None:
                reference = moved
            assert [a.tobytes() for a in moved] == [a.tobytes() for a in reference]
    print([(a.dtype.str, a.shape) for a in reference])
    for name, values in times.items():
        print(f"{name:8} {statistics.median(values):6.3f} ms per row")


if __name__ == "__main__":
    main()

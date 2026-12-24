"""Nemea NF7: how fast would the frame tier be with one native call per driver row?

Patches a tif1 tree from the outside, so ``src/`` stays as it is. Arms:

- ``control``  the tree on PYTHONPATH (``same`` is the same again, for an A/A);
- ``pool``     only `frame_codec._decode_str` changed: `take` allocates from pyarrow's system pool;
- ``native``   `tif1_native.frame_row_decode` of ``--so`` decompresses, widens and builds the strings;
- ``ideal``    rows and strings are ready before the timer starts: the limit for any native call.

The wall of ``ideal`` includes its preparation: read only its phase. With ``--lib polars`` the arms are
``control``, ``native`` (`tif1_native.ipc_row_read`) and ``ideal``.

Usage (PYTHONPATH=<tree>/src, TIF1_CACHE_DIR, TIF1_OFFLINE_MODE=true):
    python tools/perf/nemea_native_row.py check --so X.so        values bit for bit, every cached row
    python tools/perf/nemea_native_row.py kernel --so X.so       ms per row on 1, 4 and 8 threads
    python tools/perf/nemea_native_row.py split                  what the per-lap frame builds cost
    python tools/perf/nemea_native_row.py ab --so X.so --flow all [--pairs 8] [--arms control,native]
Flows: all (fetch_all_laps_telemetry), car (car_data of every driver), car1 (of one driver).
"""

import argparse
import importlib.machinery
import importlib.util
import json
import os
import statistics
import subprocess
import sys
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from itertools import pairwise, repeat

KEY = "year = 2025 AND gp LIKE '%Bahrain%' AND session = 'Race'"


def load_native(path):
    """The extension at ``path``, loaded without shadowing the installed one."""
    loader = importlib.machinery.ExtensionFileLoader("tif1_native", path)
    spec = importlib.util.spec_from_file_location("tif1_native", path, loader=loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


def stalls():
    """Memory compactions the kernel ran inside page faults so far (all processes)."""
    with open("/proc/vmstat", encoding="utf-8") as f:
        return next(int(line.split()[1]) for line in f if line.startswith("compact_stall"))


def native_expand(native, strings):
    """`cache._expand_narrow_row` on the native call; ``strings`` maps a code address to its array."""
    import pyarrow as pa

    from tif1.core_utils import frame_codec as fc
    from tif1.core_utils import frame_narrow as fn

    pool = pa.system_memory_pool()
    large_string = pa.large_string()

    def expand(blob, _codec):
        (size, tail_at, tail_len, ops), inner = fn.split_row(blob)
        buffer = pa.allocate_buffer(size, memory_pool=pool)
        view = memoryview(buffer).cast("B")  # pyarrow exports signed bytes
        columns = []

        def header():
            groups, body = fc._driver_header(memoryview(buffer))
            for _columns, _laps, lengths, specs in groups:
                for spec in specs:
                    if spec[0] == "str":
                        cats = [c.encode() for c in spec[2]]
                        columns.append((body + spec[3], sum(lengths), cats))
            return columns

        built = native.frame_row_decode(inner, view, tail_at, tail_len, ops, header)
        for (at, n, _cats), (validity, offsets, data, nulls) in zip(columns, built, strict=True):
            buffers = [None if validity is None else pa.py_buffer(validity)]
            buffers += [pa.py_buffer(offsets), pa.py_buffer(data)]
            array = pa.Array.from_buffers(large_string, n, buffers, null_count=nulls)
            strings[buffer.address + at] = array
        return buffer

    return expand


def ready_strings(strings, otherwise):
    """`frame_codec._decode_str` that takes the arrays the native call has built."""
    import numpy as np
    import pandas as pd

    dtype = pd.StringDtype("pyarrow", na_value=np.nan)

    def decode_str(cats, codes):
        array = strings.pop(codes.__array_interface__["data"][0], None)
        if array is None:
            return otherwise(cats, codes)
        return pd.arrays.ArrowStringArray(array, dtype=dtype)

    return decode_str


def pooled_decode_str(cats, codes):
    """`frame_codec._decode_str` with the result in pyarrow's system pool."""
    import numpy as np
    import pandas as pd
    import pyarrow as pa
    import pyarrow.compute as pc

    mask = codes < 0
    indices = pa.array(codes, type=pa.int32(), mask=mask if mask.any() else None)
    values = pa.array(cats, type=pa.large_string())
    taken = pc.take(values, indices, memory_pool=pa.system_memory_pool())
    return pd.arrays.ArrowStringArray(taken, dtype=pd.StringDtype("pyarrow", na_value=np.nan))


def install(arm, so, lib):
    """Patch the imported tif1 for ``arm``."""
    from tif1 import cache as cache_mod

    if arm in ("control", "same"):
        return
    if lib == "polars" and arm == "native":
        import polars as pl

        read = load_native(so).ipc_row_read
        cache_mod._polars_ipc_stream_frame = lambda body: pl.DataFrame(read(body))
        return
    if lib == "polars":  # ideal
        ready = {
            driver: (driver, json.loads(laps), frame, frame.height, None)
            for driver, laps, blob in cache_mod.get_cache().conn.execute(
                f"SELECT driver, laps, frame FROM telemetry_frames_pl_ipc WHERE {KEY}"
            )
            for frame in [cache_mod._read_polars_ipc_row(blob)]
        }
        by_blob = {  # telling the 20 rows apart by 64 bytes costs nothing at read time
            bytes(blob[300_000:300_064]): ready[driver][2]
            for driver, blob in cache_mod.get_cache().conn.execute(
                f"SELECT driver, frame FROM telemetry_frames_pl_ipc WHERE {KEY}"
            )
        }
        assert len(by_blob) == len(ready)
        cache_mod._read_polars_tier_row = lambda _c, _k, row: ready[row[0]]
        cache_mod._read_polars_ipc_row = lambda blob: by_blob[bytes(blob[300_000:300_064])]
        return
    from tif1.core_utils import frame_codec as fc

    if arm == "pool":
        fc._decode_str = pooled_decode_str
    elif arm == "native":
        strings = {}
        cache_mod._expand_narrow_row = native_expand(load_native(so), strings)
        fc._decode_str = ready_strings(strings, fc._decode_str)
    elif arm == "ideal":
        import numpy as np

        codec = cache_mod._pa_lz4_codec()
        ready, strings = {}, {}
        for driver, blob in stored_rows(KEY):
            ready[driver] = buffer = cache_mod._expand_narrow_row(blob, codec)
            groups, body = fc._driver_header(memoryview(buffer))
            for _columns, _laps, lengths, specs in groups:
                for spec in specs:
                    if spec[0] == "str":
                        at, n = body + spec[3], sum(lengths)
                        codes = np.frombuffer(buffer, "int32", n, at)
                        strings[buffer.address + at] = pooled_decode_str(spec[2], codes)._pa_array
        cache_mod._read_frame_row = lambda _c, _t, _k, driver, *_: (driver, ready[driver])
        cache_mod._decompress_row = lambda row, _codec: (*row[:-1], ready[row[0]])
        fc._decode_str = ready_strings(strings, fc._decode_str)


def stored_rows(where):
    """``(driver, blob)`` of the pandas driver rows ``where`` selects."""
    from tif1.cache import get_cache

    query = f"SELECT driver, frame FROM telemetry_frames_drv WHERE {where} ORDER BY session, driver"
    return get_cache().conn.execute(query).fetchall()


def flow(args):
    """One fresh process: the flow's time in ms as JSON on the last line."""
    import tif1

    session = tif1.get_session(2025, 4, "R", lib=args.lib)
    drivers = list(session.drivers)
    _ = session.laps
    if args.lib == "pandas":
        import tif1.core_utils.frame_codec
        import tif1.models
    install(args.arm, args.so, args.lib)
    before = stalls()
    start = time.perf_counter()
    if args.flow == "all":
        assert len(session.fetch_all_laps_telemetry()) > 1100
    else:
        for driver in drivers if args.flow == "car" else drivers[:1]:
            assert len(session.car_data[driver]) > 1000
    print(json.dumps([(time.perf_counter() - start) * 1000, stalls() - before]))


def ab(args):
    """Interleaved fresh processes: phase and wall medians, pairs won against the first arm."""
    arms = args.arms.split(",")
    phase, wall, stall = ({arm: [] for arm in arms} for _ in range(3))
    for i in range(args.pairs + 1):
        for arm in arms if i % 2 else arms[::-1]:
            command = [sys.executable, __file__, "flow", "--flow", args.flow, "--arm", arm]
            command += ["--lib", args.lib]
            start = time.perf_counter()
            out = subprocess.run(
                [*command, "--so", args.so],
                capture_output=True,
                text=True,
                env=os.environ,
                check=False,
            )
            total = (time.perf_counter() - start) * 1000
            if out.returncode:
                raise SystemExit(out.stderr[-1500:])
            if i:  # the first round only warms files
                ms, stalled = json.loads(out.stdout.splitlines()[-1])
                phase[arm].append(ms)
                wall[arm].append(total)
                stall[arm].append(stalled)
    first = arms[0]
    for arm in arms:
        won = sum(a < b for a, b in zip(phase[arm], phase[first], strict=True))
        won_wall = sum(a < b for a, b in zip(wall[arm], wall[first], strict=True))
        print(
            f"{args.lib} {args.flow:5} {arm:8} phase {statistics.median(phase[arm]):7.1f}"
            f" (min {min(phase[arm]):6.1f}, won {won}/{args.pairs})"
            f"  wall {statistics.median(wall[arm]):7.1f} (won {won_wall}/{args.pairs})"
            f"  stalls {statistics.median(stall[arm]):.0f}"
        )


def same_frame(a, b):
    """Whether two frames have the same class, labels, block layout and bits."""
    import numpy as np
    import pandas as pd

    if type(a) is not type(b) or list(a.columns) != list(b.columns) or len(a) != len(b):
        return False
    for x, y in zip(a._mgr.blocks, b._mgr.blocks, strict=True):
        if type(x) is not type(y) or list(x.mgr_locs.as_array) != list(y.mgr_locs.as_array):
            return False
        u, v = x.values, y.values
        if u.dtype != v.dtype or type(u) is not type(v):
            return False
        if isinstance(u, pd.arrays.ArrowStringArray):
            left, right = u._pa_array, v._pa_array
            if not left.equals(right) or left.null_count != right.null_count:
                return False
        elif isinstance(u, pd.arrays.IntegerArray):
            if not (np.array_equal(u._data, v._data) and np.array_equal(u._mask, v._mask)):
                return False
        elif u.dtype == object:
            if not all(p is q or p == q for p, q in zip(u.ravel(), v.ravel(), strict=True)):
                return False
        elif np.ascontiguousarray(u).tobytes() != np.ascontiguousarray(v).tobytes():
            return False
    return True


def check_polars(args):
    """Every cached polars row: schema, bits, chunks, categories; then damaged rows."""
    import random

    import polars as pl

    from tif1 import cache as cache_mod

    read = load_native(args.so).ipc_row_read
    query = "SELECT driver, frame FROM telemetry_frames_pl_ipc ORDER BY session, driver"
    rows = cache_mod.get_cache().conn.execute(query).fetchall()
    nulls = 0
    for driver, blob in rows:
        want, got = cache_mod._read_polars_ipc_row(blob), pl.DataFrame(read(blob[8:]))
        assert want.schema == got.schema, driver
        assert want.n_chunks() == got.n_chunks() == 1
        for name in want.columns:
            a, b = want[name], got[name]
            assert a.null_count() == b.null_count()
            nulls += a.null_count()
            if a.dtype == pl.Float64:  # bits, not values: NaN payloads and -0.0 count
                a, b = (s.fill_null(0.0).to_numpy().tobytes() for s in (a, b))
                assert a == b, (driver, name)
            else:
                assert a.equals(b, null_equal=True), (driver, name)
        del want, got
    blob = rows[0][1]
    rng = random.Random(7)
    refused = same = other = only_polars_refuses = 0
    cuts = [blob[8 : 8 + rng.randrange(len(blob) - 8)] for _ in range(20)]
    flips = []
    for i in range(300):
        bad = bytearray(blob[8:])
        bad[rng.randrange(6000 if i % 2 else len(bad))] ^= 1 << rng.randrange(8)
        flips.append(bytes(bad))
    whole = pl.DataFrame(read(blob[8:]))
    for bad in cuts + flips:
        try:
            frame = pl.DataFrame(read(bad))
        except (ValueError, pl.exceptions.PolarsError):
            refused += 1
            continue
        # The tier's rows have no checksum: a flipped value byte is not visible to any reader.
        if frame.schema == whole.schema and frame.equals(whole):
            same += 1
        else:
            other += 1
            only_polars_refuses += cache_mod._polars_ipc_stream_frame(bad) is None
    print(
        f"polars rows {len(rows)} identical, nulls {nulls}; damaged rows {len(cuts + flips)}: "
        f"refused {refused}, read unchanged {same}, read with other values {other} "
        f"(of these polars' own reader refuses {only_polars_refuses})"
    )


def stored_regions(header, body):
    """``(first byte, end)`` of everything a driver blob stores."""
    yield 0, body
    for _columns, _laps, lengths, specs in header:
        n = sum(lengths)
        for spec in specs:
            kind = spec[0]
            if kind in ("np", "str"):
                yield body + spec[-2], body + spec[-2] + spec[-1]
            elif kind == "Int64":
                yield body + spec[2], body + spec[2] + 8 * n
                yield body + spec[3], body + spec[3] + n
            elif kind == "obj":
                for column in spec[2]:
                    if column[0] == "dict":
                        yield body + column[2], body + column[2] + column[3]


def check(args):
    """Every cached driver row: buffer, lap frames, merged frame; then damaged rows."""
    if args.lib == "polars":
        check_polars(args)
        return
    import numpy as np

    from tif1 import cache as cache_mod
    from tif1.core_utils import frame_codec as fc
    from tif1.core_utils import frame_narrow as fn
    from tif1.models import Telemetry

    strings = {}
    expand = native_expand(load_native(args.so), strings)
    plain, taking = fc._decode_str, ready_strings(strings, fc._decode_str)
    codec = cache_mod._pa_lz4_codec()
    rows = stored_rows("1 = 1")
    laps = groups = columns = nulls = 0
    for driver, blob in rows:
        want, got = cache_mod._expand_narrow_row(blob, codec), expand(blob, None)
        header, body = fc._driver_header(memoryview(want))
        differs = np.flatnonzero(np.frombuffer(want, "u1") != np.frombuffer(got, "u1"))
        for start, stop in stored_regions(header, body):  # the rest is alignment padding
            assert not ((differs >= start) & (differs < stop)).any(), (driver, start)
        groups += len(header)
        columns += len(strings)
        nulls += sum(array.null_count for array in strings.values())
        fc._decode_str = plain
        a = fc.DriverFrameSource(want, Telemetry)
        fc._decode_str = taking
        b = fc.DriverFrameSource(got, Telemetry)
        fc._decode_str = plain
        assert not strings, "an array was built for a column the decoder does not read"
        left, right = a.frames(), b.frames()
        assert list(left) == list(right)
        assert all(same_frame(left[lap], right[lap]) for lap in left), driver
        assert same_frame(
            a.merged(a.laps, drop_repeats=True), b.merged(b.laps, drop_repeats=True)
        ), driver
        laps += len(left)
    blob = rows[0][1]
    raised = 0
    plan, inner = fn.split_row(blob)
    damaged = [blob[: len(blob) // 2], blob[:-9], blob[:9000] + b"\xff" * 64 + blob[9064:]]
    for i in range(6):  # each op moved outside the row
        ops = [list(op) for op in plan[3]]
        ops[i % len(ops)][1] = plan[0] - 3
        damaged.append(fn.row_prefix((*plan[:3], [tuple(op) for op in ops])) + bytes(inner))
    for bad in damaged:
        try:
            expand(bad, None)
        except (OverflowError, ValueError):
            raised += 1
    print(
        f"rows {len(rows)} identical, laps {laps}, layout groups {groups}, str columns {columns}, "
        f"nulls {nulls}; damaged rows refused {raised}/{len(damaged)}"
    )


def kernel(args):
    """ms per row for the 20 race rows, buffers kept alive as a session keeps them."""
    from tif1 import cache as cache_mod
    from tif1.core_utils import frame_codec as fc

    if args.lib == "polars":
        import polars as pl

        read = load_native(args.so).ipc_row_read
        query = f"SELECT frame FROM telemetry_frames_pl_ipc WHERE {KEY}"
        bodies = [bytes(blob)[8:] for (blob,) in cache_mod.get_cache().conn.execute(query)]
        time_calls(
            {
                "polars reader": cache_mod._polars_ipc_stream_frame,
                "native": lambda body: pl.DataFrame(read(body)),
            },
            bodies,
        )
        return
    codec = cache_mod._pa_lz4_codec()
    strings = {}
    native = native_expand(load_native(args.so), strings)
    rows = [blob for _, blob in stored_rows(KEY)]
    import numpy as np

    def python(blob, decode_str=None):
        buffer = cache_mod._expand_narrow_row(blob, codec)
        groups, body = fc._driver_header(memoryview(buffer))
        for _columns, _laps, lengths, specs in groups:
            for spec in specs:
                if spec[0] == "str":
                    codes = np.frombuffer(buffer, "int32", sum(lengths), body + spec[3])
                    decode_str(spec[2], codes)
        return buffer

    calls = {
        "python": lambda b: python(b, fc._decode_str),
        "python, system pool": lambda b: python(b, pooled_decode_str),
        "native": lambda b: native(b, None),
    }
    time_calls(calls, rows, strings.clear)


def time_calls(calls, rows, after=lambda: None):
    """Print each call's time for ``rows`` on 1, 4 and 8 threads (interleaved, 8 rounds)."""
    for threads in (1, 4, 8):
        times = {name: [] for name in calls}
        with ThreadPoolExecutor(threads) as pool:
            for i in range(9):
                for name in calls if i % 2 else reversed(calls):
                    start = time.perf_counter()
                    kept = list(pool.map(calls[name], rows))
                    times[name].append((time.perf_counter() - start) * 1000)
                    after()
                    del kept
        for name, ms in times.items():
            print(
                f"threads {threads} {name:20} 20 rows {statistics.median(ms[1:]):6.1f} ms"
                f" (min {min(ms):5.1f}), per row {statistics.median(ms[1:]) / len(rows):.2f}"
            )


def split(_args):
    """The 1,128 lap frames of a race: total, and the part spent inside numpy and pandas calls.

    `map` calls the same constructors from C with no bytecode between them, which is what a native
    loop would do: the difference to the total is all a native per-lap split could save.
    """
    import gc

    from tif1 import cache as cache_mod
    from tif1.core_utils import frame_codec as fc
    from tif1.core_utils import pandas_blocks as pb
    from tif1.models import Telemetry

    codec = cache_mod._pa_lz4_codec()
    sources = [
        fc.DriverFrameSource(cache_mod._expand_narrow_row(blob, codec), Telemetry)
        for _, blob in stored_rows(KEY)
    ]
    gc.disable()
    totals, inside = [], []

    def run(function, *columns):
        start = time.perf_counter()
        out = list(map(function, *columns))
        run.ms += (time.perf_counter() - start) * 1000
        return out

    for _ in range(7):
        start = time.perf_counter()
        frames = [source.frames() for source in sources]
        totals.append((time.perf_counter() - start) * 1000)
        del frames
        run.ms = 0.0
        for source in sources:
            for g, (_columns, laps, offsets, _parts) in enumerate(source._groups):
                builder = source._builder(g)
                rows = [slice(a, b) for a, b in pairwise(offsets)]
                wide = [(slice(None), r) for r in rows]
                blocks = []
                for code, values, extra, placement in builder._plan:
                    places, two = repeat(placement), repeat(2)
                    if code == fc._P_NP:
                        cut = run(values.__getitem__, wide)
                        blocks.append(run(pb._NUMPY_BLOCK_CLASS, cut, places, two))
                    elif code in (fc._P_TD, fc._P_TDN):
                        cut = run(values.__getitem__, wide)
                        cut = run(extra[0], cut, repeat(extra[1]))
                        blocks.append(run(pb._DATETIMELIKE_BLOCK_CLASS, cut, places, two))
                    elif code == fc._P_INT:
                        data = run(values.__getitem__, rows)
                        mask = run(extra.__getitem__, rows)
                        cut = run(pb._INTEGER_ARRAY_SIMPLE_NEW, data, mask)
                        blocks.append(run(pb._EXTENSION_BLOCK_CLASS, cut, places, two))
                    elif code == fc._P_WRAP:
                        dtype = values.dtype
                        cut = run(values.__getitem__, wide)
                        start = time.perf_counter()
                        cut = [extra(x, dtype=dtype) for x in cut]
                        run.ms += (time.perf_counter() - start) * 1000
                        blocks.append(run(pb._DATETIMELIKE_BLOCK_CLASS, cut, places, two))
                    else:  # str
                        starts = offsets[:-1]
                        sizes = [b - a for a, b in pairwise(offsets)]
                        run(values.slice, starts, sizes)
                        cut = [builder_str(fc, values, extra, r) for r in rows[:1]] * len(rows)
                        blocks.append(run(pb._EXTENSION_BLOCK_CLASS, cut, places, two))
                axes = [[builder._column_index, pb._range_index(r.stop - r.start)] for r in rows]
                managers = run(
                    pb._BlockManager, list(zip(*blocks, strict=True)), axes, repeat(False)
                )
                start = time.perf_counter()
                deque((builder._from_mgr(m, axes=m.axes) for m in managers), maxlen=0)
                run.ms += (time.perf_counter() - start) * 1000
                assert len(managers) == len(laps)
        inside.append(run.ms)
    print(
        f"1,128 lap frames: {statistics.median(totals):.1f} ms, inside numpy/pandas calls "
        f"{statistics.median(inside):.1f} ms"
    )


def builder_str(fc, chunked, dtype, r):
    """One `str` slice as the frame builder makes it (only its block is timed)."""
    import pandas as pd

    return fc._str_slice(
        pd.arrays.ArrowStringArray, chunked, dtype, r.start, r.stop - r.start, fc._array_layout()[0]
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["check", "kernel", "split", "flow", "ab"])
    parser.add_argument("--so", default="")
    parser.add_argument("--flow", choices=["all", "car", "car1"], default="all")
    parser.add_argument("--arm", default="control")
    parser.add_argument("--arms", default="control,pool,native,ideal")
    parser.add_argument("--lib", choices=["pandas", "polars"], default="pandas")
    parser.add_argument("--pairs", type=int, default=8)
    args = parser.parse_args()
    {"check": check, "kernel": kernel, "split": split, "flow": flow, "ab": ab}[args.mode](args)


if __name__ == "__main__":
    main()

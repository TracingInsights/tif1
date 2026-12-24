"""Serial parts of the polars all-laps read, one thread, in process (Nemea NF4).

Prints the time of: reading a row's bytes, decoding it, concatenating the driver
frames, slicing 1,128 laps from the concatenated frame or from each driver's own
frame, and wrapping them. Environment as for ``phases.py``.
"""

import json
import resource
import statistics
import time

import tif1
from tif1 import cache as c

s = tif1.get_session(2025, "Bahrain Grand Prix", "Race", lib="polars")
_ = s.laps
import polars as pl  # noqa: E402

T = c._POLARS_IPC_TABLE
ca = c.get_cache()
key = (2025, s.gp, s.session)
index = ca.conn.execute(
    f"SELECT driver, rowid, length(frame), laps FROM {T} WHERE year=? AND gp=? AND session=?", key
).fetchall()
conn = ca._open_reader()
read, decode, faults, size = [], [], [], []
frames = []
for driver, rowid, nbytes, laps in index:
    t = time.perf_counter()
    _, _, body = c._reader_polars_row(conn, key, driver, rowid, nbytes)
    read.append((time.perf_counter() - t) * 1e3)
    f0 = resource.getrusage(resource.RUSAGE_SELF).ru_minflt
    t = time.perf_counter()
    frame = c._polars_ipc_stream_frame(body)
    decode.append((time.perf_counter() - t) * 1e3)
    faults.append(resource.getrusage(resource.RUSAGE_SELF).ru_minflt - f0)
    size.append(nbytes)
    frames.append((driver, json.loads(laps), frame))
print(
    f"rows {len(index)}, blob MB {sum(size) / 1e6:.1f}, frame MB {sum(f.estimated_size() for *_, f in frames) / 1e6:.1f}"
)
print(f"read ms: first {read[0]:.1f}, median {statistics.median(read):.2f}, sum {sum(read):.1f}")
print(
    f"decode ms: first {decode[0]:.1f}, median {statistics.median(decode):.2f}, sum {sum(decode):.1f}, faults/row {statistics.median(faults)}"
)
for _rep in range(3):
    t = time.perf_counter()
    combined = pl.concat([f for *_, f in frames], how="vertical", rechunk=False)
    t1 = time.perf_counter()
    a, off = {}, 0
    for d, laps, _ in frames:
        for lap, n in laps:
            a[(d, lap)] = combined.slice(off, n)
            off += n
    t2 = time.perf_counter()
    b = {}
    for d, laps, f in frames:
        off = 0
        for lap, n in laps:
            b[(d, lap)] = f.slice(off, n)
            off += n
    t3 = time.perf_counter()
    w = {k: s._adopt_telemetry_frame(v, k[0]) for k, v in b.items()}
    t4 = time.perf_counter()
    print(
        f"concat {1e3 * (t1 - t):.2f}  slices of the whole {1e3 * (t2 - t1):.2f}  "
        f"slices per driver {1e3 * (t3 - t2):.2f}  adopt {1e3 * (t4 - t3):.2f}"
    )
assert all(a[k].equals(b[k]) and a[k].n_chunks() == b[k].n_chunks() == 1 for k in a)
print(frames[0][2].schema)

"""The pooled polars tier read against ``pl.read_ipc`` on the cached rows (Mycenae M11).

    PYTHONPATH=src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true python tools/perf/m11/compare_readers.py

Reads all drivers of the primed race and qualifying twice, with the eager
stream reader and with ``pl.read_ipc``, and compares order, schema, chunks and
every value. Exits with an error on the first difference.
"""

import sys

import polars as pl
from polars.testing import assert_frame_equal

import tif1.cache as c

cache = c.get_cache()
fallbacks: list[int] = []
real = pl.read_ipc
pl.read_ipc = lambda *a, **k: fallbacks.append(1) or real(*a, **k)
for session in ("Race", "Qualifying"):
    key = (2025, "Bahrain%20Grand%20Prix", session)
    spans = cache.conn.execute(
        f"SELECT driver, laps FROM {c._POLARS_IPC_TABLE} WHERE year = ? AND gp = ? AND session = ?",
        key,
    ).fetchall()
    refs = [(driver, int(lap)) for driver, laps in spans for lap, _ in c.json_loads(laps)]
    reads = []
    for reader in (None, False):
        c._IPC_STREAM_READER = reader
        fallbacks.clear()
        reads.append(cache.get_telemetry_frames_batch(*key, refs, lib="polars"))
        if len(fallbacks) != (0 if reader is None else len(spans)):
            sys.exit(f"{session}: {len(fallbacks)} pl.read_ipc calls with reader {reader}")
    new, old = reads
    if list(new) != list(old) or len(new) != len(refs):
        sys.exit(f"{session}: the laps or their order differ")
    for ref, frame in old.items():
        assert_frame_equal(new[ref], frame, check_exact=True, categorical_as_str=False)
        if new[ref].schema != frame.schema or new[ref].n_chunks("all") != frame.n_chunks("all"):
            sys.exit(f"{session} {ref}: schema or chunks differ")
    print(f"{session}: {len(spans)} drivers, {len(refs)} laps identical")
if "pyarrow" in sys.modules:
    sys.exit("pyarrow was imported: the pyarrow reader answered")

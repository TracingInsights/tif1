"""Digest of the polars all-laps telemetry of the cached race and qualifying (Nemea NF4).

    PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true python tools/perf/nf4/compare.py

Prints one line per session: laps, a hash of the key order, classes, schemas and
chunk counts, and a hash of every value. Run it on two trees: the lines must match.
"""

import hashlib

import tif1

for name in ("Race", "Qualifying"):
    s = tif1.get_session(2025, "Bahrain Grand Prix", name, lib="polars")
    frames = s.fetch_all_laps_telemetry()
    shape, values = hashlib.sha256(), hashlib.sha256()
    for ref, frame in frames.items():
        assert frame.session is s
        assert frame.driver == ref[0]
        shape.update(
            repr((ref, type(frame), frame.shape, frame.schema, frame.n_chunks("all"))).encode()
        )
        values.update(repr(ref).encode())
        for column in frame.columns:
            values.update(repr(frame.get_column(column).to_list()).encode())
    print(name, len(frames), shape.hexdigest()[:16], values.hexdigest()[:16])

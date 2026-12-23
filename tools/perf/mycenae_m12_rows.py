"""Mycenae M12: rebuild the polars frame-tier rows with this tree and compare them.

The shared warm cache holds rows an earlier writer stored, so a warm parity run
on it never reads a row of the new writer. ``--rebuild`` deletes the polars IPC
rows of a private copy of the cache and lets ``fetch_all_laps_telemetry()``
write them again (offline, from the payload tier). ``--compare OLD`` does that,
then reads every row of both caches with the three readers of the tier
(polars' stream reader, ``pl.read_ipc``, pyarrow) and reports rows that differ
in lap spans, schema, values or chunks.

Usage (from the repo root, through tools/perf/heavy.py):
    TIF1_CACHE_DIR=$R/cache/M12 TIF1_OFFLINE_MODE=true PYTHONPATH=src \
        python tools/perf/mycenae_m12_rows.py --rebuild
    ... python tools/perf/mycenae_m12_rows.py --compare $R/cache/warm
"""

from __future__ import annotations

import argparse
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

TABLE = "telemetry_frames_pl_ipc"
KEY = "year, gp, session, driver"


def _open(cache_dir: str, mode: str) -> sqlite3.Connection:
    path = Path(cache_dir).resolve() / "cache.sqlite"
    return sqlite3.connect(f"{path.as_uri()}?mode={mode}", uri=True)


def _rebuild(cache_dir: str) -> None:
    conn = _open(cache_dir, "rw")
    sessions = conn.execute(f"SELECT DISTINCT year, gp, session FROM {TABLE}").fetchall()
    print("deleted", conn.execute(f"DELETE FROM {TABLE}").rowcount, "rows of", sessions)
    conn.commit()
    conn.close()
    from urllib.parse import unquote

    import tif1

    for year, gp, session in sessions:
        loaded = tif1.get_session(year, unquote(gp), unquote(session), lib="polars")
        print(session, len(loaded.fetch_all_laps_telemetry()), "frames")


def _compare(old_dir: str, new_dir: str) -> None:
    import polars as pl
    from polars.testing import assert_frame_equal

    from tif1.cache import _read_polars_ipc, _read_polars_ipc_row

    readers = (_read_polars_ipc_row, pl.read_ipc, _read_polars_ipc)
    old, new = _open(old_dir, "ro"), _open(new_dir, "ro")
    keys = old.execute(f"SELECT {KEY} FROM {TABLE} ORDER BY {KEY}").fetchall()
    assert keys == new.execute(f"SELECT {KEY} FROM {TABLE} ORDER BY {KEY}").fetchall()
    query = f"SELECT laps, frame FROM {TABLE} WHERE year = ? AND gp = ? AND session = ? "
    query += "AND driver = ?"
    different = rewritten = 0
    sizes = [0, 0]
    for key in keys:
        (laps_a, blob_a), (laps_b, blob_b) = (c.execute(query, key).fetchone() for c in (old, new))
        sizes = [sizes[0] + len(blob_a), sizes[1] + len(blob_b)]
        rewritten += blob_a != blob_b
        try:
            assert laps_a == laps_b, "lap spans"
            for read in readers:
                a, b = read(blob_a), read(blob_b)
                assert a.schema == b.schema, "schema"
                assert a.n_chunks("all") == b.n_chunks("all"), "chunks"
                assert_frame_equal(a, b, check_exact=True)
        except AssertionError as e:
            different += 1
            print("DIFFERENT", key, str(e)[:300])
    print(f"{len(keys)} rows, {rewritten} with other bytes, {different} differ; bytes {sizes}")


def main() -> None:
    """Run one of the two modes on ``TIF1_CACHE_DIR``."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--rebuild", action="store_true")
    parser.add_argument("--compare", default="")
    args = parser.parse_args()
    cache_dir = os.environ["TIF1_CACHE_DIR"]
    if args.rebuild:
        if Path(cache_dir).name == "warm":
            parser.error("refusing to change the shared cache: use a copy")
        _rebuild(cache_dir)
    if args.compare:
        # The rows must come from the current writer: rebuild them first.
        subprocess.run([sys.executable, str(Path(__file__).resolve()), "--rebuild"], check=True)
        _compare(args.compare, cache_dir)


if __name__ == "__main__":
    main()

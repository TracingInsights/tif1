"""Paros P3: a copy of a warm cache whose race telemetry is stored as columnar file bodies only.

    python tools/perf/paros_p3_body_cache.py --cache $R/cache/warm --files $C/out/files.pkl --out $C/out/body

Copies `cache.sqlite` of `--cache` to `--out`, then for the 2025 Bahrain race deletes the lap payload rows
(`telemetry_cache`) and every telemetry frame row of both backends, and inserts the `tel.v3` bodies of the
served files (`files.pkl` of `paros_p3_cold.py`) into `telemetry_files`. Every telemetry surface of the race
read from the copy goes through the body path: run `delphi_parity.py` on it and compare with the digest of
the original cache. `--rows-only` drops only the frame rows: the same frames rebuilt from the lap rows,
the reference for a body copy. Needs a tree with the `telemetry_files` table on `PYTHONPATH`.

Pitfalls: the copy is as large as the original (check `du` first: the sandbox gives a worker 400 MB). The
qualifying session keeps its rows. Lap rows the files lack are kept.
"""

from __future__ import annotations

import argparse
import pickle
import shutil
import sqlite3
from pathlib import Path
from urllib.parse import quote

YEAR, GP, SESSION = 2025, "Bahrain Grand Prix", "Race"
FRAME_TABLES = (
    "telemetry_frames",
    "telemetry_frames_pl",
    "telemetry_frames_pl_ipc",
    "telemetry_frames_drv",
)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache", required=True)
    parser.add_argument("--files", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument(
        "--rows-only",
        action="store_true",
        help="drop the frame rows only (keep lap rows, no bodies)",
    )
    args = parser.parse_args()
    out = Path(args.out)
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    source = sqlite3.connect(f"file:{Path(args.cache) / 'cache.sqlite'}?mode=ro", uri=True)
    target = sqlite3.connect(out / "cache.sqlite")
    source.backup(target)
    source.close()

    from tif1.cache import Cache
    from tif1.core_utils.columnar_telemetry import decode_driver_file

    Cache(out).close()  # creates the telemetry_files table
    files, _ = pickle.loads(Path(args.files).read_bytes())
    gp = quote(GP, safe="")
    marker = f"{GP}/{SESSION}/"
    bodies = []
    held: dict[tuple[str, int], list[int]] = {}
    for path, body in files.items():
        if "/tel.v3." not in path or marker not in path:
            continue
        driver, name = path.rsplit("/", 2)[-2:]
        first = int(name.split(".")[2])
        bodies.append((YEAR, gp, SESSION, driver, first, body))
        held[driver, first] = list(decode_driver_file(body))
    key = (YEAR, gp, SESSION)
    stored: set[tuple[str, int]] = set()
    for _, _, _, driver, first, _ in bodies:
        # A file can lack laps of its ten: only the ones it holds lose their row.
        stored.update((driver, lap) for lap in held[driver, first])
    rows = target.execute(
        "SELECT driver, lap FROM telemetry_cache WHERE year = ? AND gp = ? AND session = ?", key
    ).fetchall()
    if args.rows_only:  # the reference: the same frames rebuilt from the lap rows
        bodies = []
        stored = set()
    target.executemany(
        "DELETE FROM telemetry_cache WHERE year = ? AND gp = ? AND session = ? "
        "AND driver = ? AND lap = ?",
        [(*key, d, lap) for d, lap in rows if (d, lap) in stored],
    )
    for table in FRAME_TABLES:
        target.execute(f"DELETE FROM {table} WHERE year = ? AND gp = ? AND session = ?", key)
    target.executemany("INSERT OR REPLACE INTO telemetry_files VALUES (?, ?, ?, ?, ?, ?)", bodies)
    target.commit()
    left = target.execute(
        "SELECT count(*) FROM telemetry_cache WHERE year = ? AND gp = ? AND session = ?", key
    ).fetchone()[0]
    target.execute("VACUUM")
    target.close()
    print(
        f"{len(bodies)} bodies, {len(rows) - left} lap rows removed, {left} kept, "
        f"{(out / 'cache.sqlite').stat().st_size / 1e6:.0f} MB"
    )


if __name__ == "__main__":
    main()

"""Digest of every polars way to a driver's joined telemetry (Nemea FL2): run it on two trees and diff.

    PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true python tools/perf/nemea_fl2_compare.py

One line per scenario and session (2025 Bahrain race and qualifying): a hash of class, driver, session
binding, schema, chunk lengths, null counts and values of the frames in order, whether `to_numpy()` of a
column can be written to, and which of numpy, pandas and pyarrow the reads imported. Each scenario runs
in its own process.
"""

import hashlib
import subprocess
import sys

import polars as pl

import tif1


def digest(session, frames) -> str:
    loaded = [m for m in ("numpy", "pandas", "pyarrow") if m in sys.modules]
    h = hashlib.sha256()
    writable = set()
    for frame in frames:
        chunks = [c.chunk_lengths() for c in frame.get_columns()]
        h.update(repr((type(frame).__name__, frame.driver, frame.session is session)).encode())
        h.update(repr((frame.schema, frame.shape, chunks)).encode())
        for column in frame.get_columns():
            h.update(repr((column.name, column.null_count())).encode())
            h.update(column.hash().to_numpy().tobytes())
        if frame.height:
            writable.add(frame["Speed"].to_numpy().flags.writeable)
    return f"{len(frames)} {h.hexdigest()[:20]} writable={sorted(writable)} imports={loaded}"


def laps_order(s):
    return list(dict.fromkeys(s.laps["Driver"].to_list()))


def telemetry_first(s):
    first = [s.laps.pick_driver(d).telemetry for d in laps_order(s)]
    return first + [s.car_data[d] for d in s.drivers] + [s.laps.pick_drivers("VER").telemetry]


def lone_laps_first(s):
    lone = [s.laps.pick_drivers(d).pick_fastest().telemetry for d in s.drivers[1:9:3]]
    return lone + [s.car_data[d] for d in s.drivers]


def lap_frames_after(s):
    loop = [s.car_data[d] for d in s.drivers[:8]]
    laps = [lap.telemetry for _, lap in s.laps.pick_driver("NOR").iterlaps()]
    part = s.laps.pick_driver("VER").pick_laps(range(2, 9)).telemetry
    every = s.fetch_all_laps_telemetry()
    return [*loop, *laps, part, *every.values(), *(s.car_data[d] for d in s.drivers)]


def with_laps(change):
    def run(s):
        table = change(s.laps)
        s._laps = type(s.laps)._from_frame(table, s) if hasattr(s.laps, "_from_frame") else table
        frames = [s.car_data[d] for d in s.drivers]
        return frames + [s.laps.pick_driver(d).telemetry for d in laps_order(s)]

    return run


def edited(s):
    """In-place edits of returned frames, then the same requests again."""
    out = []
    for d in s.drivers[:7]:
        frame = s.car_data[d]
        frame[0, "Speed"] = -1.0
        frame.replace_column(0, frame.get_column(frame.columns[0]).clone())
        frame.get_column("RPM").to_numpy(writable=True)[:] = 0
        code = frame.driver
        out += [frame, s.laps.pick_driver(code).telemetry]
        out[-1][5, "Speed"] = -2.0
        out += [s.laps.pick_driver(code).telemetry, s.laps.pick_driver(code).pick_laps(3).telemetry]
        out[-1][0, "Speed"] = -3.0
        out += [s.laps.pick_driver(code).telemetry]
    return out + list(s.fetch_all_laps_telemetry().values())


def loaded(s):
    s.load()
    return [s.car_data[d] for d in s.drivers]


def threads(s):
    from concurrent.futures import ThreadPoolExecutor

    _ = s.laps
    with ThreadPoolExecutor(6) as pool:
        return list(pool.map(lambda d: s.car_data[d], s.drivers))


def start_moved(laps):
    return laps.with_columns(pl.col("LapStartTime") + pl.duration(milliseconds=250))


SCENARIOS = {
    "loop": lambda s: [s.car_data[d] for d in s.drivers],
    "reversed": lambda s: [s.car_data[d] for d in reversed(s.drivers)],
    "laps order": lambda s: [s.car_data[d] for d in laps_order(s)],
    "ver": lambda s: [s.car_data["VER"], s.laps.pick_driver("VER").get_telemetry()],
    "telemetry first": telemetry_first,
    "lone laps first": lone_laps_first,
    "lap frames after": lap_frames_after,
    "laps dropped": with_laps(lambda laps: laps.filter(pl.col("LapNumber") % 5 != 3)),
    "laps reversed": with_laps(lambda laps: laps.reverse()),
    "laps repeated": with_laps(lambda laps: pl.concat([laps, laps.head(40)])),
    "start moved": with_laps(start_moved),
    "edited": edited,
    "loaded": loaded,
    "threads": threads,
}

if __name__ == "__main__":
    if len(sys.argv) == 3:
        name, ident = sys.argv[1:]
        try:
            s = tif1.get_session(2025, 4, ident, lib="polars")
            print(f"{name} {ident}: {digest(s, SCENARIOS[name](s))}")
        except Exception as e:  # the two trees must fail alike
            print(f"{name} {ident}: {type(e).__name__}: {e}")
    else:
        for name in SCENARIOS:
            for ident in ("R", "Q"):
                subprocess.run([sys.executable, __file__, name, ident], check=True)

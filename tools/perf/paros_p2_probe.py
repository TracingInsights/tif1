"""Paros P2 probe: the polars frames of a wave, built one by one and joined per driver.

    python tools/perf/box_run.py --id P2 -- '$PY tools/perf/paros_p2_probe.py --cache $R/cache/warm'

Reads the lap payloads of 2025 Bahrain (race, or `--session Qualifying`) from a primed cache, encodes them to
`tel.v3` files with this tree and decodes them again (`--source columnar`, what a cold wave hands to the frame
builder) or takes the natively decoded lap JSON (`--source json`, what the payload tier hands to it). Then it
times, in one quiet thread and with the cyclic GC off as in `Session`:

- `one_by_one`: `_create_telemetry_df` and `_session_telemetry` per lap (the build before P2);
- `joined`: `Session._grouped_lap_frames` and the same loop around it (the build with P2);
- `joined_only`: the `_grouped_lap_frames` call alone.

It also checks that both give the same frames: class, schema (names, order, dtypes), values and nulls
(`DataFrame.equals` and the digest of `corinth_c8_cold_local.py`), chunks, column flags, driver and session.

`--memory one_by_one|joined|joined_keep` builds the frames once in a fresh process, keeps them and the payloads
(as the session memo does) and prints the growth of the resident memory and of the memory numpy allocated
(`tracemalloc`: numpy reports its buffers there, polars does not); `joined_keep` also keeps the payloads' original
arrays, as a holder would that the joined build cannot rebind; `--sharing` prints whether polars copies a
numpy array of each payload dtype into a `Series` or shares it.

Pitfalls: needs the offline environment `box_run.py` sets (`TIF1_OFFLINE_MODE=true`, `TIF1_CACHE_DIR` = the
primed cache); the cache is only read. The encoder takes ~10 s for a race. A `tif1` without
`_grouped_lap_frames` (the control) prints the `one_by_one` time only.
"""

import argparse
import gc
import json
import sqlite3
import statistics
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import corinth_c8_cold_local as harness


def _payloads(cache: str, session, source: str) -> dict[str, dict[int, dict]]:
    from tif1.cache import _decode_sqlite_value
    from tif1.core_utils.columnar_telemetry import decode_driver_file, encode_driver_files
    from tif1.core_utils.json_utils import decode_telemetry_payload

    conn = sqlite3.connect(f"file:{Path(cache) / 'cache.sqlite'}?mode=ro", uri=True)
    raw_laps: dict[str, dict[int, bytes]] = defaultdict(dict)
    for driver, lap, data in conn.execute(
        "SELECT driver, lap, data FROM telemetry_cache WHERE year = ? AND gp = ? AND session = ?",
        (session.year, session.gp, session.session),
    ):
        raw = _decode_sqlite_value(data)
        raw = raw if isinstance(raw, bytes) else raw.encode()
        raw_laps[driver][int(lap)] = b'{"tel":' + raw + b"}"

    def one(item):
        driver, laps = item
        decoded = {lap: decode_telemetry_payload(p)["tel"] for lap, p in laps.items()}
        if source == "json":
            return driver, decoded
        out: dict[int, dict] = {}
        for blob in encode_driver_files(decoded, level=3).values():
            out.update(decode_driver_file(blob))
        return driver, out

    with ThreadPoolExecutor(4) as pool:
        return dict(pool.map(one, raw_laps.items()))


def _one_by_one(session, entries):
    from tif1.core_utils import helpers

    out = []
    for driver, lap, tel in entries:
        frame = helpers._create_telemetry_df(
            tel, driver, lap, "polars", clock=session._lap_clock(driver, lap)
        )
        out.append(None if frame is None else session._session_telemetry(frame, driver))
    return out


def _joined(session, entries):
    from tif1.core_utils import helpers

    cut = session._grouped_lap_frames(entries)
    out = []
    for position, (driver, lap, tel) in enumerate(entries):
        frame = cut.get(position)
        if frame is None:
            frame = helpers._create_telemetry_df(
                tel, driver, lap, "polars", clock=session._lap_clock(driver, lap)
            )
        out.append(None if frame is None else session._session_telemetry(frame, driver))
    return out


def _timed(call, reps: int) -> dict[str, float]:
    times = []
    for _ in range(reps):
        gc.collect()
        gc.disable()
        t0 = time.perf_counter()
        result = call()
        times.append(1000 * (time.perf_counter() - t0))
        gc.enable()
        del result
    return {"median": round(statistics.median(times), 1), "min": round(min(times), 1)}


def _differences(first, second) -> dict[str, int]:
    found: dict[str, int] = defaultdict(int)
    for a, b in zip(first, second, strict=True):
        if a is None or b is None:
            found["none"] += a is not b
            continue
        found["class"] += type(a) is not type(b)
        found["schema"] += a.schema != b.schema or a.columns != b.columns
        found["values"] += not a.equals(b)
        found["driver"] += a.driver != b.driver
        found["session"] += a.session is not b.session
        found["chunks"] += a.n_chunks("all") != b.n_chunks("all")
        for name in a.columns:
            if name in b.columns and a[name].flags != b[name].flags:
                found[f"flags:{name}"] += 1
    return dict(found)


def _rss_mb() -> float:
    import os

    with open("/proc/self/statm", encoding="utf-8") as handle:
        return int(handle.read().split()[1]) * os.sysconf("SC_PAGE_SIZE") / 1e6


def _sharing(entries) -> dict[str, object]:
    """Whether ``pl.Series`` shares the numpy buffer of each payload channel (one lap)."""
    import numpy as np
    import polars as pl

    out: dict[str, object] = {}
    for key, values in entries[0][2].items():
        if not isinstance(values, np.ndarray):
            continue
        probe = values.copy()
        series = pl.Series(key, probe, nan_to_null=probe.dtype.kind == "f")
        before = series[1]
        probe[1] = 7
        out[key] = f"{probe.dtype} {'shared' if series[1] != before else 'copied'}"
    return out


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache", required=True)
    parser.add_argument("--session", default=harness.SESSION)
    parser.add_argument("--source", default="columnar", choices=["columnar", "json"])
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--drivers", type=int, default=0, help="only the first N drivers (0: all)")
    parser.add_argument("--no-digest", action="store_true")
    parser.add_argument("--memory", choices=["one_by_one", "joined", "joined_keep"])
    parser.add_argument("--sharing", action="store_true")
    args = parser.parse_args()

    import tif1

    session = tif1.get_session(harness.YEAR, harness.GP, args.session, lib="polars")
    refs = session._telemetry_lap_refs(session.laps)
    payloads = _payloads(args.cache, session, args.source)
    drivers = list(dict.fromkeys(driver for driver, _ in refs))
    if args.drivers:
        drivers = drivers[: args.drivers]
    entries = [
        (driver, lap, payloads[driver][lap])
        for driver, lap in refs
        if driver in drivers and lap in payloads.get(driver, {})
    ]
    rows = sum(len(tel["time"]) for _d, _l, tel in entries)
    if args.sharing:
        print(json.dumps(_sharing(entries), indent=1))
    if args.memory:
        import tracemalloc

        kept = (
            [list(tel.values()) for _d, _l, tel in entries] if args.memory == "joined_keep" else []
        )
        gc.collect()
        tracemalloc.start()
        before = _rss_mb()
        build = _one_by_one if args.memory == "one_by_one" else _joined
        frames = build(session, entries)
        gc.collect()
        numpy_now, numpy_peak = tracemalloc.get_traced_memory()
        print(
            json.dumps(
                {
                    "memory": args.memory,
                    "rss_growth_mb": round(_rss_mb() - before, 1),
                    "traced_now_mb": round(numpy_now / 1e6, 1),
                    "traced_peak_mb": round(numpy_peak / 1e6, 1),
                }
            )
        )
        del frames, kept
        return
    out: dict[str, object] = {"laps": len(entries), "drivers": len(drivers), "rows": rows}
    has_joined = hasattr(session, "_grouped_lap_frames")
    _one_by_one(session, entries[:20])  # first calls of the process
    out["one_by_one"] = _timed(lambda: _one_by_one(session, entries), args.reps)
    if has_joined:
        out["joined"] = _timed(lambda: _joined(session, entries), args.reps)
        out["joined_only"] = _timed(lambda: session._grouped_lap_frames(entries), args.reps)
        out["one_by_one_again"] = _timed(lambda: _one_by_one(session, entries), args.reps)
        out["laps_joined"] = len(session._grouped_lap_frames(entries))
        first, second = _one_by_one(session, entries), _joined(session, entries)
        out["differences"] = _differences(first, second)
        if not args.no_digest:
            out["digest_equal"] = harness._frame_digest(first) == harness._frame_digest(second)
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()

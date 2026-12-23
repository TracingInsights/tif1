"""Digest what the ``*_async`` session methods return, to compare two trees (Mycenae M18).

    PYTHONPATH=<tree>/src python tools/perf/mycenae_m18_parity.py --lib polars --out a.json
    python tools/perf/mycenae_m18_parity.py --compare a.json b.json

Reads the cache in TIF1_CACHE_DIR with outgoing connections refused. Every
method runs on a new session of the race and of the qualifying, with an empty
and then with a filled process-global lap cache. Dictionaries are compared by key:
the telemetry map follows the order in which the drivers' rows finish decoding,
which changes from run to run. ``delphi_parity.py`` covers the
synchronous calls only. Run it through tools/perf/heavy.py. ``--no-laps-tier``
hides the laps frame tier, so the laps are built from the cached payloads.
"""

import argparse
import asyncio
import hashlib
import json
import socket
import sys
from pathlib import Path


def _cells(series) -> bytes:
    """The column's cells as bytes: raw for plain numbers, ``repr`` of the list otherwise."""
    if hasattr(series, "null_count"):  # polars
        plain = series.null_count() == 0 and (
            series.dtype.is_numeric() or series.dtype.is_temporal()
        )
    else:
        plain = (
            getattr(series.dtype, "kind", "O") in "iufmM"
            and type(series.dtype).__module__ == "numpy.dtypes"
        )
    return series.to_numpy().tobytes() if plain else repr(series.to_list()).encode()


def digest(value) -> object:
    """A comparable description of ``value``: class, columns, dtypes, order and cells."""
    if isinstance(value, dict):
        whole = hashlib.sha1()
        for key in sorted(value):
            whole.update(repr((key, digest(value[key]))).encode())
        return ["dict", len(value), whole.hexdigest()]
    name = f"{type(value).__module__}.{type(value).__qualname__}"
    if hasattr(value, "to_numpy") and hasattr(value, "columns"):
        columns = list(value.columns)
        cells = hashlib.sha1()
        for column in columns:
            series = value[column]
            cells.update(_cells(series))
        dtypes = value.dtypes
        index = getattr(value, "index", None)
        return [
            name,
            list(value.shape),
            columns,
            [str(d) for d in dtypes],
            repr(index)[:200],
            cells.hexdigest(),
        ]
    return [name, repr(value)]


def collect(lib: str, laps_tier: bool, sessions: str) -> dict:
    """Digests of every async method, keyed ``session/lap cache state/method``."""
    import tif1
    from tif1.cache import clear_lap_cache

    if not laps_tier:
        tif1.core.Session._laps_from_frame_tier = lambda *_args: None

    calls = {
        "laps": lambda s: s.laps_async(),
        "fastest": lambda s: s.get_fastest_laps_async(),
        "fastest_two": lambda s: s.get_fastest_laps_async(drivers=["VER", "LEC"]),
        "fastest_overall": lambda s: s.get_fastest_laps_async(by_driver=False),
        "fastest_tel": lambda s: s.get_fastest_lap_tel_async(),
        "fastest_tels": lambda s: s.get_fastest_laps_tels_async(),
        "driver_laps": lambda s: s.fetch_driver_laps_parallel(["VER", "HAM", "XXX"]),
        "all_tel": lambda s: s.fetch_all_laps_telemetry_async(),
    }
    out: dict = {}

    async def run() -> None:
        for ident in sessions.split(","):
            clear_lap_cache()
            for state in ("empty", "filled"):
                for name, call in calls.items():
                    if state == "empty":
                        clear_lap_cache()
                    session = tif1.get_session(2025, 4, ident, lib=lib)
                    out[f"{ident}/{state}/{name}"] = digest(await call(session))
                if state == "empty":
                    clear_lap_cache()
                session = await tif1.get_session(2025, 4, ident, lib=lib).load_async()
                for name in ("laps", "weather", "race_control_messages", "drivers", "results"):
                    out[f"{ident}/{state}/load.{name}"] = digest(getattr(session, name))
                out[f"{ident}/{state}/load.laps.session"] = session.laps.session is session

    asyncio.run(run())
    return out


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lib", default="polars")
    parser.add_argument("--out")
    parser.add_argument("--no-laps-tier", action="store_true")
    parser.add_argument("--sessions", default="R,Q")
    parser.add_argument("--compare", nargs=2)
    args = parser.parse_args()
    if args.compare:
        a, b = (json.loads(Path(path).read_text(encoding="utf-8")) for path in args.compare)
        differ = [key for key in sorted(set(a) | set(b)) if a.get(key) != b.get(key)]
        print(f"{len(a)} / {len(b)} surfaces, {len(differ)} differ", *differ, sep="\n  ")
        return bool(differ)

    def refuse(self, address):
        raise OSError("network blocked by the probe")

    socket.socket.connect = refuse
    result = collect(args.lib, not args.no_laps_tier, args.sessions)
    with open(args.out, "w", encoding="utf-8") as handle:
        json.dump(result, handle, indent=1)
    print(len(result), "surfaces")
    return 0


if __name__ == "__main__":
    sys.exit(main())

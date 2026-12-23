"""Mycenae M15: digests of ``get_fastest_laps_tels`` in every form, for a control/candidate compare.

Covers the race and qualifying of the primed cache, with and without
``load()``: repeated calls with the first result changed in place between
them, driver subsets, the overall fastest lap, the async twin, the frame
``get_fastest_lap_tel`` serves afterwards, and the batch assembly of many
other laps. Temporal columns are hashed as int64 nanoseconds.

    PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
        python tools/perf/mycenae_m15_parity.py --lib pandas --out a.json
    python tools/perf/mycenae_m15_parity.py --compare a.json b.json

Run it with ``TIF1_DISABLE_NATIVE=1`` too: orjson payloads take another route.
"""

import argparse
import asyncio
import hashlib
import json
import sys
from pathlib import Path


def _hash(value) -> str:
    return hashlib.blake2b(repr(value).encode(), digest_size=12).hexdigest()


def digest(frame, lib: str) -> dict:
    out: dict = {"class": type(frame).__name__, "shape": list(frame.shape), "columns": []}
    if lib == "polars":
        import polars as pl

        out["bound"] = [getattr(frame, "session", None) is not None, getattr(frame, "driver", None)]
        for s in frame.get_columns():
            v = s.cast(pl.Int64) if s.dtype.is_temporal() else s
            out["columns"].append([s.name, str(s.dtype), _hash(v.to_list())])
        return out
    out["index"] = [type(frame.index).__name__, _hash(list(frame.index))]
    out["labels"] = [type(frame.columns).__name__, str(frame.columns.dtype)]
    for name in frame.columns:
        s = frame[name]
        v = s.to_numpy().view("i8") if s.dtype.kind in "mM" else s.array
        out["columns"].append([name, str(s.dtype), type(s.array).__name__, _hash(list(v))])
    return out


def spoil(frame, lib: str) -> None:
    """Change a returned frame in place, as user code may."""
    if lib == "polars":
        import polars as pl

        frame.replace_column(0, pl.Series("Spoiled", [0] * frame.height))
        frame[0, "Speed"] = -1.0
        return
    frame.loc[0, "Speed"] = -1.0
    frame.loc[1, "Driver"] = "XXX"
    frame["Added"] = 1
    del frame["RPM"]


def build(lib: str) -> dict:
    import tif1
    from tif1.cache import get_cache

    out: dict = {}
    for ident in ("R", "Q"):
        for loaded in (False, True):

            def fresh(ident=ident, loaded=loaded):
                s = tif1.get_session(2025, 4, ident, lib=lib)
                if loaded:
                    s.load()
                    s.laps  # noqa: B018
                return s

            key = f"{ident}/{'load' if loaded else 'raw'}"
            s = fresh()
            for call in (1, 2, 3):
                tel = s.get_fastest_laps_tels()
                out[f"{key}/call{call}"] = digest(tel, lib)
                spoil(tel, lib)
            out[f"{key}/fastest_after"] = digest(s.get_fastest_lap_tel(), lib)
            for name, kwargs in (
                ("one", {"drivers": ["NOR"]}),
                ("three", {"drivers": ["VER", "HAM", "NOR"]}),
                ("overall_of", {"by_driver": False, "drivers": ["LEC", "PIA"]}),
                ("overall", {"by_driver": False}),
            ):
                out[f"{key}/{name}"] = digest(s.get_fastest_laps_tels(**kwargs), lib)
                out[f"{key}/{name}/again"] = digest(s.get_fastest_laps_tels(**kwargs), lib)
            s = fresh()
            out[f"{key}/one_first"] = digest(s.get_fastest_laps_tels(drivers=["NOR"]), lib)
            out[f"{key}/then_all"] = digest(s.get_fastest_laps_tels(), lib)
            s = fresh()
            for call in (1, 2):
                tel = asyncio.run(s.get_fastest_laps_tels_async())
                out[f"{key}/async{call}"] = digest(tel, lib)
                spoil(tel, lib)
            s = fresh()
            tel = asyncio.run(s.get_fastest_lap_tel_async())
            out[f"{key}/async_overall"] = digest(tel, lib)
        # Other laps: leaders without a car ahead, short and in/out laps, all drivers.
        codes = [info["driver"] for info in s._drivers_data]
        for lap in (1, 2, 3, 10, 14, 20, 33, 45, 57):
            refs = [(code, lap) for code in codes]
            hits = get_cache().get_telemetry_batch(s.year, s.gp, s.session, refs)
            tels = [(*ref, hits[ref]) for ref in refs if hits.get(ref)]
            if tels:
                out[f"{ident}/batch{lap}"] = digest(s._assemble_telemetry_batch(tels), lib)
                out[f"{ident}/batch{lap}/single"] = digest(
                    s._assemble_telemetry_batch(tels[:1]), lib
                )
    module = sys.modules.get("tif1.core_utils.merged_telemetry")
    print("merged route loaded:", module is not None)
    return out


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--lib", default="pandas")
    p.add_argument("--out")
    p.add_argument("--compare", nargs=2)
    a = p.parse_args()
    if a.compare:
        x, y = (json.loads(Path(f).read_text(encoding="utf-8")) for f in a.compare)
        bad = [k for k in sorted({*x, *y}) if x.get(k) != y.get(k)]
        for k in bad:
            print("DIFF", k)
            left, right = x.get(k) or {}, y.get(k) or {}
            for field in sorted({*left, *right}):
                if left.get(field) != right.get(field):
                    print("  ", field, str(left.get(field))[:300], "|", str(right.get(field))[:300])
        print(f"{len(x)} / {len(y)} surfaces, {len(bad)} differ")
        return 1 if bad else 0
    result = build(a.lib)
    if a.out:
        Path(a.out).write_text(json.dumps(result), encoding="utf-8")
    print(len(result), "surfaces")
    return 0


if __name__ == "__main__":
    sys.exit(main())

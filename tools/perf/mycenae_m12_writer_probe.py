"""Mycenae M12: what the polars frame-tier writer costs a fresh process, offline.

Each child builds one or more drivers' lap frames from the payload tier of a primed
cache, then encodes each driver's frame with one writer and prints the step
times, the row size and which of numpy/pyarrow it imported. The parent
interleaves the writers over fresh interpreters.

Writers: ``arrow`` (``cache._write_polars_ipc`` of the control: pyarrow's file
writer), ``stream`` (polars' eager ``write_ipc_stream``), ``file`` (polars'
``write_ipc``, a query plan); ``+lists`` decodes the payloads with orjson.

Usage (from the repo root, through tools/perf/heavy.py):
    TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true PYTHONPATH=src \
        python tools/perf/mycenae_m12_writer_probe.py --reps 8 --drivers VER
"""

from __future__ import annotations

import argparse
import json
import statistics
import subprocess
import sys
import time
from pathlib import Path

GP = "Bahrain%20Grand%20Prix"
WRITERS = ("arrow", "stream", "file")


def _child(writer: str, drivers: list[str], orjson_lists: bool) -> None:
    out: dict[str, object] = {}
    t0 = time.perf_counter()

    def mark(name: str) -> None:
        nonlocal t0
        now = time.perf_counter()
        out[name] = round((now - t0) * 1000, 2)
        t0 = time.perf_counter()

    import polars as pl

    from tif1.cache import get_cache
    from tif1.core_utils import json_utils
    from tif1.core_utils.helpers import _create_telemetry_df

    mark("import_polars_tif1")
    if orjson_lists:
        import tif1.cache as cache_mod

        cache_mod.decode_telemetry_payload = json_utils.json_loads
    refs = [(d, lap) for d in drivers for lap in range(1, 58)]
    payloads = get_cache().get_telemetry_batch(2025, GP, "Race", refs)
    mark("decode")
    out["numpy_after_decode"] = "numpy" in sys.modules
    by_driver: dict[str, list] = {}
    for driver, lap in refs:
        payload = payloads.get((driver, lap))
        if payload:
            frame = _create_telemetry_df(payload, driver, lap, "polars", clock=(lap * 10**11, 0))
            by_driver.setdefault(driver, []).append(frame)
    mark("build")
    out["numpy_after_build"] = "numpy" in sys.modules
    size = 0
    for frames in by_driver.values():
        whole = pl.concat(frames, how="vertical", rechunk=True)
        if writer == "arrow":
            import pyarrow as pa
            import pyarrow.ipc as pa_ipc

            table = whole.to_arrow(compat_level=pl.CompatLevel.newest())
            sink = pa.BufferOutputStream()
            options = pa_ipc.IpcWriteOptions(compression="lz4")
            with pa_ipc.new_file(sink, table.schema, options=options) as w:
                w.write_table(table)
            blob = sink.getvalue().to_pybytes()
        elif writer == "stream":
            blob = whole.write_ipc_stream(
                None, compression="lz4", compat_level=pl.CompatLevel.newest()
            ).getvalue()
        else:
            blob = whole.write_ipc(
                None, compression="lz4", compat_level=pl.CompatLevel.newest()
            ).getvalue()
        size += len(blob)
    mark("write")
    out["bytes"] = size
    out["numpy"] = "numpy" in sys.modules
    out["pyarrow"] = "pyarrow" in sys.modules
    print(json.dumps(out))


def main() -> None:
    """Interleave the arms and print medians."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--child", default="")
    parser.add_argument("--lists", action="store_true")
    parser.add_argument("--drivers", default="VER")
    parser.add_argument("--reps", type=int, default=8)
    parser.add_argument("--arms", default="arrow,stream,file,stream+lists")
    args = parser.parse_args()
    if args.child:
        _child(args.child, args.drivers.split(","), args.lists)
        return
    arms = [(a.removesuffix("+lists"), a.endswith("+lists")) for a in args.arms.split(",")]
    records: dict[tuple[str, bool], list[dict]] = {arm: [] for arm in arms}
    for rep in range(args.reps):
        for arm in arms if rep % 2 == 0 else arms[::-1]:
            command = [sys.executable, str(Path(__file__).resolve()), "--child", arm[0]]
            command += ["--drivers", args.drivers, *(["--lists"] if arm[1] else [])]
            t0 = time.perf_counter()
            done = subprocess.run(command, capture_output=True, text=True, check=True)
            record = json.loads(done.stdout.strip().splitlines()[-1])
            record["wall"] = (time.perf_counter() - t0) * 1000
            records[arm].append(record)
    for arm, rows in records.items():
        steps = ("wall", "import_polars_tif1", "decode", "build", "write", "bytes")
        text = " ".join(f"{s}={statistics.median(r[s] for r in rows):.1f}" for s in steps)
        flags = {k: rows[0][k] for k in rows[0] if k.startswith(("numpy", "pyarrow"))}
        print(f"{arm[0]:7}{'lists' if arm[1] else 'native'}: {text} {flags}")


if __name__ == "__main__":
    main()

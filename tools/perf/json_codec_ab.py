"""Compare two JSON libraries with orjson's interface on tif1's own payloads: same answers, and speed.

    python tools/perf/json_codec_ab.py orjson meteorjson --rounds 15

The payloads come from ``tests/fixtures/perf/payloads.bin.xz`` (2025 Bahrain race and qualifying files,
telemetry of four drivers), so it needs no network and no cache. It first checks that both libraries give
equal objects from ``loads`` and equal bytes from ``dumps`` (lists, and numpy arrays as the native decoder
returns them); a difference ends the run with exit code 1. Then it times them in turns, in an order that
changes every round, and prints the median time per round and the median of the per-round ratios.
``import`` is a fresh interpreter per sample.

Both libraries must be installed; tif1 needs only the one in ``core_utils/json_codec.py``. Install the
other one in a folder of its own: ``uv pip install --target DIR orjson==3.13.0`` and ``PYTHONPATH=DIR``.
Give one name twice to see the noise. Run it on a quiet machine. ``--check`` does the comparison of the answers only.
"""

import argparse
import importlib
import lzma
import statistics
import struct
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import numpy as np

BUNDLE = Path(__file__).resolve().parents[2] / "tests" / "fixtures" / "perf" / "payloads.bin.xz"


def read_payloads(loads: Callable[[Any], Any]) -> tuple[list[bytes], list[bytes]]:
    """Return the session files and the telemetry files of the perf fixture."""
    raw = lzma.decompress(BUNDLE.read_bytes())
    (head_len,) = struct.unpack_from("<Q", raw, 0)
    manifest = loads(raw[8 : 8 + head_len])
    area = raw[8 + head_len :]
    files = [area[o : o + n] for _, o, n in manifest["json"]]
    laps = [area[row[-2] : row[-2] + row[-1]] for row in manifest["telemetry"]]
    return files, laps


def as_arrays(payload: Any) -> Any:
    """Turn number lists into numpy arrays, as the native telemetry decoder does."""
    if isinstance(payload, dict):
        return {key: as_arrays(value) for key, value in payload.items()}
    if isinstance(payload, list) and payload:
        if all(type(item) is int for item in payload):
            return np.array(payload, dtype=np.int64)
        if all(type(item) in (int, float) for item in payload):
            return np.array(payload, dtype=np.float64)
    return payload


def import_ms(name: str) -> float:
    """Milliseconds for ``import name`` in a new interpreter."""
    code = (
        "import json, datetime, uuid, zoneinfo, dataclasses, enum, time; t = time.perf_counter(); "
        f"import {name}; print((time.perf_counter() - t) * 1e3)"
    )
    return float(
        subprocess.run([sys.executable, "-c", code], capture_output=True, check=True).stdout
    )


def main() -> int:
    """Check the answers, then time both libraries."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("control")
    parser.add_argument("candidate")
    parser.add_argument("--rounds", type=int, default=15)
    parser.add_argument("--check", action="store_true", help="compare the answers only")
    args = parser.parse_args()
    names = (args.control, args.candidate)
    libs = {name: importlib.import_module(name) for name in names}
    first, second = (libs[name] for name in names)
    files, laps = read_payloads(first.loads)

    file_objects = [first.loads(raw) for raw in files]
    lap_objects = [first.loads(raw) for raw in laps]
    lap_arrays = [as_arrays(obj) for obj in lap_objects]
    option = first.OPT_SERIALIZE_NUMPY
    wrong = 0
    for raws, objects in ((files, file_objects), (laps, lap_objects)):
        wrong += sum(repr(second.loads(r)) != repr(o) for r, o in zip(raws, objects, strict=True))
    for objects in (file_objects, lap_objects, lap_arrays):
        wrong += sum(
            first.dumps(o, option=option) != second.dumps(o, option=option) for o in objects
        )
    print(f"{len(files)} files, {len(laps)} laps: {wrong} different answers")
    if wrong or args.check:
        return int(wrong > 0)

    cases: dict[str, Callable[[Any], None]] = {
        "loads session files": lambda lib: [lib.loads(raw) for raw in files] and None,
        "loads telemetry": lambda lib: [lib.loads(raw) for raw in laps] and None,
        "dumps session files": lambda lib: (
            [lib.dumps(o, option=option) for o in file_objects] and None
        ),
        "dumps telemetry lists": lambda lib: (
            [lib.dumps(o, option=option) for o in lap_objects] and None
        ),
        "dumps telemetry arrays": lambda lib: (
            [lib.dumps(o, option=option) for o in lap_arrays] and None
        ),
    }
    print(f"{'case':<24}{names[0]:>14}{names[1]:>14}{'ratio':>9}")
    for label, run in (*cases.items(), ("import", None)):
        times: tuple[list[float], list[float]] = ([], [])
        for index in range(args.rounds + 1):
            for side in (0, 1) if index % 2 else (1, 0):
                if run is None:
                    elapsed = import_ms(names[side])
                else:
                    start = time.perf_counter()
                    run(libs[names[side]])
                    elapsed = (time.perf_counter() - start) * 1e3
                if index:  # the first round warms up
                    times[side].append(elapsed)
        ratio = statistics.median(b / a for a, b in zip(*times, strict=True))
        a, b = (statistics.median(values) for values in times)
        print(f"{label:<24}{a:>11.2f} ms{b:>11.2f} ms{ratio:>9.3f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

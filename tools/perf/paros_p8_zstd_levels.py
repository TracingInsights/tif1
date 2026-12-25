"""Size and time of the zstd frame of ``tel.v3`` files at several settings (Paros P8).

It reads every ``tel.v3.*.bin`` under a folder that ``tools/data/encode_driver_telemetry.py`` wrote,
takes the decompressed body of each file and compresses it again with each setting. It prints, per
setting, the total size, the size against level 19, the compression time and the decompression time.
The body is the same in every row, so every row decodes to the same bits.

Run it from a tree root, on the sandbox::

    $PY tools/perf/paros_p8_zstd_levels.py $C/out/files --levels 3,9,12,15,17,19,22

Settings: a plain number is a zstd level. ``19:btopt``, ``19:btultra`` and ``19:btultra2`` are level 19
with that strategy. ``19:tl64`` is level 19 with a target length of 64.

Pitfalls: it needs the ``zstandard`` package (the stdlib ``compression.zstd`` of Python 3.14 has other
names for the parameters). Times are one pass on one thread: run it alone on the machine when the
times matter. The size of a file is the frame plus 16 bytes of magic and length, which the tool adds.
"""

from __future__ import annotations

import argparse
import struct
import time
from pathlib import Path

import zstandard

HEAD = 16  # magic (8) + decompressed size (u64)
STRATEGIES = {
    "btopt": zstandard.STRATEGY_BTOPT,
    "btultra": zstandard.STRATEGY_BTULTRA,
    "btultra2": zstandard.STRATEGY_BTULTRA2,
    "btlazy2": zstandard.STRATEGY_BTLAZY2,
}


def compressor(setting: str, size: int) -> zstandard.ZstdCompressor:
    """The compressor of a setting such as ``19``, ``19:btopt`` or ``19:tl64``."""
    level, _, option = setting.partition(":")
    if not option:
        return zstandard.ZstdCompressor(level=int(level))
    overrides: dict[str, int] = {}
    if option in STRATEGIES:
        overrides["strategy"] = STRATEGIES[option]
    elif option.startswith("tl"):
        overrides["target_length"] = int(option[2:])
    else:
        raise SystemExit(f"unknown option {option!r}")
    params = zstandard.ZstdCompressionParameters.from_level(
        int(level), source_size=size, **overrides
    )
    return zstandard.ZstdCompressor(compression_params=params)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("folder", type=Path)
    parser.add_argument("--levels", default="3,9,12,15,17,19,22")
    args = parser.parse_args()

    bodies: list[bytes] = []
    stored = 0
    decompress = zstandard.ZstdDecompressor()
    for path in sorted(args.folder.rglob("tel.v*.bin")):
        blob = path.read_bytes()
        (raw_size,) = struct.unpack_from("<Q", blob, 8)
        bodies.append(decompress.decompress(blob[HEAD:], max_output_size=raw_size))
        stored += len(blob)
    if not bodies:
        raise SystemExit("no tel.v*.bin files")
    raw_total = sum(len(body) for body in bodies)
    print(f"{len(bodies)} files, {stored / 1e6:.3f} MB stored, {raw_total / 1e6:.2f} MB of bodies")

    results: list[tuple[str, int, float, float]] = []
    for setting in args.levels.split(","):
        start = time.perf_counter()
        frames = [compressor(setting, len(body)).compress(body) for body in bodies]
        packed = time.perf_counter() - start
        start = time.perf_counter()
        for frame, body in zip(frames, bodies, strict=True):
            if decompress.decompress(frame, max_output_size=len(body)) != body:
                raise SystemExit(f"{setting}: round trip differs")
        unpacked = time.perf_counter() - start
        size = sum(len(frame) for frame in frames) + HEAD * len(frames)
        results.append((setting, size, packed, unpacked))
    reference = next((size for setting, size, _p, _u in results if setting == "19"), stored)
    print(f"{'setting':<12} {'MB':>8} {'vs 19':>8} {'compress s':>11} {'decompress s':>13}")
    for setting, size, packed, unpacked in results:
        print(
            f"{setting:<12} {size / 1e6:8.3f} {100 * (size / reference - 1):+7.2f}% "
            f"{packed:11.2f} {unpacked:13.3f}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

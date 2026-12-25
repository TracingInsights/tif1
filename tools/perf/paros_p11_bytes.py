"""Paros P11: bytes, encode time and decode time of the columnar telemetry files, per encoder part.

    PYTHONPATH=$C/out/native:src $PY tools/perf/paros_p11_bytes.py --cache $R/cache/warm \\
        --arms full,-ahead,-deltas,-dec,-xor,none --check --decode --out .agents/perf-paros/P11_bytes.json

    # the v2 control (the integration tree, tif1-native 0.3.0): one arm, "tree"
    PYTHONPATH=$R/INT/src $PY tools/perf/paros_p11_bytes.py --cache $R/cache/warm --arms tree --decode

It reads every lap payload of the 2025 Bahrain race and qualifying from a primed cache, encodes each
driver's files (ten laps per file, or `--chunk`) with the encoder of the tree on `PYTHONPATH`, and prints
per session and arm: the bytes of all files, the encoder's CPU time, and with `--decode` the time to
decode every file on one thread (zstd frame plus `tif1_native.tel_decode_file`, best of `--reps` per
file). Arms (version 3 trees, `columnar_telemetry._ENCODER_PARTS`): `full` (every part), `-<part>` (all
but one; `-a-b` all but those), `none` (no part), `tree` (the tree's encoder as it is: the only arm of a version 2 tree).
Trees whose `encode_driver_file` takes `neighbours` (Paros P13) get all laps of the driver, so the
files at a border carry their pad rows. `--check` decodes every file of the first arm with the three decoders of
`tools/data/encode_driver_telemetry.py` (whole file, column by column, numpy twins) and compares every
lap bit for bit with the payload (no frames: the tool `--verify` does those). `--save DIR` writes the
first arm's files as `DIR/<session>/<driver>/<name>`.

Pitfalls: a tree without the tif1-native that reads its version decodes with the numpy twins (the
decode time is then not the native one): the tool prints `native_columnar_decoder_available()` and the
extension's version. About 40 s per arm and session on four processes.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "data"))

SESSIONS = ("Race", "Qualifying")


def _parts_for(arm: str) -> frozenset[str] | None:
    from tif1.core_utils import columnar_telemetry as ct

    every = getattr(ct, "_ENCODER_PARTS", None)
    if arm == "tree" or every is None:
        return None
    if arm == "full":
        return frozenset(every)
    if arm == "none":
        return frozenset()
    if arm.startswith("-") and set(arm[1:].split("-")) <= set(every):
        return frozenset(every) - set(arm[1:].split("-"))
    if arm.startswith("+") and arm[1:] in every:
        return frozenset({arm[1:]})
    raise SystemExit(f"unknown arm {arm!r}")


def _encoder_kwargs(ct: object) -> set[str]:
    import inspect

    return set(inspect.signature(ct.encode_driver_file).parameters)  # type: ignore[attr-defined]


def encode_driver(job: tuple[str, str, str, list[str], int, bool, str | None]) -> dict:
    """Worker: one driver's files per arm, with sizes, CPU times and the decoder check."""
    import paros_p5_encode as enc

    from tif1.core_utils import columnar_telemetry as ct

    cache, session, driver, arms, chunk, check, save = job
    enc.SESSIONS = (session,)
    laps = enc._decoded(enc._driver_laps(cache, session, driver))
    groups: dict[int, dict[int, dict]] = {}
    for lap, tel in laps.items():
        groups.setdefault((lap - 1) // chunk * chunk + 1, {})[lap] = tel
    default = getattr(ct, "_ENCODER_PARTS", None)
    out: dict = {"driver": driver, "arms": {}, "bad": []}
    for index, arm in enumerate(arms):
        parts = _parts_for(arm)
        if parts is not None:
            ct._ENCODER_PARTS = parts
        try:
            t0 = time.process_time()
            # all laps of the driver as neighbours (the pad rows of Paros P13), when the
            # tree's encoder takes them
            around = {"neighbours": laps} if "neighbours" in _encoder_kwargs(ct) else {}
            files = {
                f"tel.v{ct.FORMAT_VERSION}.{first}.bin": ct.encode_driver_file(
                    group, level=19, **around
                )
                for first, group in sorted(groups.items())
            }
            cpu = time.process_time() - t0
        finally:
            if default is not None:
                ct._ENCODER_PARTS = default
        out["arms"][arm] = {
            "bytes": sum(map(len, files.values())),
            "cpu_s": cpu,
            "files": len(files),
        }
        if index == 0:
            out["files"] = files
            if save:
                folder = Path(save) / session / driver
                folder.mkdir(parents=True, exist_ok=True)
                for name, blob in files.items():
                    (folder / name).write_bytes(blob)
            if check:
                import encode_driver_telemetry as tool

                for name, blob in files.items():
                    first = int(name.split(".")[2])
                    want = groups[first]
                    for number, decoder in enumerate(tool._DECODERS):
                        decoded = decoder(blob)
                        if sorted(decoded) != sorted(want):
                            out["bad"].append(f"decoder {number} {driver}/{name}: laps differ")
                            continue
                        for lap, tel in decoded.items():
                            problem = tool._same(want[lap], tel)
                            if problem:
                                out["bad"].append(
                                    f"decoder {number} {driver}/{name} lap {lap}: {problem}"
                                )
    return out


def decode_times(files: dict[str, bytes], reps: int) -> dict:
    """Best-of-``reps`` time of each file: the zstd frame, then the whole-file decode."""
    from tif1.core_utils import columnar_telemetry as ct
    from tif1.core_utils import json_utils
    from tif1.core_utils.json_utils import DictionaryChannel

    native = json_utils.NATIVE_TEL_DECODE_FILE
    if native is not None and files:
        try:
            native(ct._decompress(next(iter(files.values()))), DictionaryChannel)
        except ValueError:  # an older tif1-native: the column decoder, as decode_driver_file does
            native = None
    frame = decode = 0.0
    per_file = []
    for blob in files.values():
        best_frame = best_decode = float("inf")
        for _ in range(reps):
            t0 = time.perf_counter()
            body = ct._decompress(blob)
            t1 = time.perf_counter()
            if native is not None:
                native(body, DictionaryChannel)
            else:
                ct.decode_driver_file(blob)
            t2 = time.perf_counter()
            best_frame = min(best_frame, t1 - t0)
            whole = t2 - t1
            if native is None:  # decode_driver_file unpacked the zstd frame again
                whole = max(0.0, whole - (t1 - t0))
            best_decode = min(best_decode, whole)
        frame += best_frame
        decode += best_decode
        per_file.append(best_frame + best_decode)
    per_file.sort()
    return {
        "files": len(files),
        "frame_ms": 1000 * frame,
        "decode_ms": 1000 * decode,
        "median_file_ms": 1000 * per_file[len(per_file) // 2] if per_file else 0.0,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache", required=True)
    parser.add_argument("--sessions", default=",".join(SESSIONS))
    parser.add_argument("--arms", default="full")
    parser.add_argument("--chunk", type=int, default=10)
    parser.add_argument("--procs", type=int, default=4)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--decode", action="store_true")
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--save")
    parser.add_argument("--drivers", type=int, default=0, help="only the first N drivers")
    parser.add_argument("--out")
    args = parser.parse_args()

    import paros_p5_encode as enc

    from tif1.core_utils import json_utils

    native = sys.modules.get("tif1_native")
    print(
        f"tif1-native {getattr(native, '__version__', None)}, columnar kernels "
        f"{json_utils.native_columnar_decoder_available()}, tel_decode_file "
        f"{json_utils.NATIVE_TEL_DECODE_FILE is not None}, cpus {os.cpu_count()}",
        flush=True,
    )
    arms = args.arms.split(",")
    summary: dict = {}
    for session in args.sessions.split(","):
        enc.SESSIONS = (session,)
        drivers = enc._drivers(args.cache, session)
        if args.drivers:
            drivers = drivers[: args.drivers]
        jobs = [(args.cache, session, d, arms, args.chunk, args.check, args.save) for d in drivers]
        with ProcessPoolExecutor(args.procs) as pool:
            results = list(pool.map(encode_driver, jobs))
        mine: dict = {"arms": {}}
        for arm in arms:
            size = sum(r["arms"][arm]["bytes"] for r in results)
            cpu = sum(r["arms"][arm]["cpu_s"] for r in results)
            files = sum(r["arms"][arm]["files"] for r in results)
            mine["arms"][arm] = {"bytes": size, "cpu_s": cpu, "files": files}
        bad = [b for r in results for b in r["bad"]]
        mine["bad"] = bad[:20]
        mine["bad_count"] = len(bad)
        base = mine["arms"][arms[0]]["bytes"]
        for arm in arms:
            row = mine["arms"][arm]
            print(
                f"{session} {arm:>8}: {row['bytes'] / 1e6:.3f} MB in {row['files']} files "
                f"({100 * (row['bytes'] / base - 1):+.2f}% against {arms[0]}), encode CPU {row['cpu_s']:.1f} s",
                flush=True,
            )
        if args.check:
            per = [sum(b.startswith(f"decoder {k} ") for b in bad) for k in range(3)]
            print(
                f"{session} check (3 decoders, bit for bit): {len(bad)} differences "
                f"(per decoder {per}) {bad[:3]}"
            )
        if args.decode:
            files = {f"{r['driver']}/{n}": b for r in results for n, b in r["files"].items()}
            mine["decode"] = decode_times(files, args.reps)
            d = mine["decode"]
            print(
                f"{session} decode on one thread, {arms[0]}: {d['files']} files, zstd {d['frame_ms']:.1f} ms + "
                f"decoder {d['decode_ms']:.1f} ms = {(d['frame_ms'] + d['decode_ms']) / d['files']:.3f} ms per file "
                f"(median {d['median_file_ms']:.3f})",
                flush=True,
            )
        summary[session] = mine
    if args.out:
        Path(args.out).write_text(json.dumps(summary, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()

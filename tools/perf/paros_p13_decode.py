"""Paros P13: decode time of the columnar telemetry files with and without the pad rows, interleaved.

What it does: encodes every driver of the 2025 Bahrain race and qualifying from a primed cache twice with
the tree's encoder: arm `A` (`_ENCODER_PARTS` without `pads`: the start tie-break only) and arm `AB` (every
part). Then, per round, it decodes every file of both arms with `tif1_native.tel_decode_file` called
directly (no Python fallback), one thread, alternating the arms file by file (`A`, `AB`, `AB`, `A`, ...),
and keeps per file and arm the best of `--reps`. An A/A arm (`A` timed twice) shows the noise. Prints the
summed best time per arm and session (zstd frame excluded: the frame is the same work for both), and the
share of files where `AB` was slower.

How to run (sandbox, tree root; the tree's own build of tif1-native first on PYTHONPATH)::

    PYTHONPATH=$C/out/native:src $R/venv4/bin/python tools/perf/paros_p13_decode.py \\
        --cache $R/cache/warm [--reps 15] [--procs 4]

Pitfalls: a tif1-native built before the pad rows decodes `AB` files without an error and with wrong
values; the script checks every decoded lap of the first round against the numpy twins and stops on a
difference. It prints `tif1_native.__file__`: make sure it is the build of this tree.
"""

from __future__ import annotations

import argparse
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))


def _encode(job: tuple[str, str, str]) -> dict[str, dict[str, bytes]]:
    import paros_p5_encode as enc

    from tif1.core_utils import columnar_telemetry as ct

    cache, session, driver = job
    enc.SESSIONS = (session,)
    laps = enc._decoded(enc._driver_laps(cache, session, driver))
    default = ct._ENCODER_PARTS
    out: dict[str, dict[str, bytes]] = {}
    for arm, parts in (("A", default - {"pads"}), ("AB", default)):
        ct._ENCODER_PARTS = parts
        try:
            out[arm] = {f"{driver}/{n}": b for n, b in ct.encode_driver_files(laps).items()}
        finally:
            ct._ENCODER_PARTS = default
    return out


def _same(a: dict, b: dict) -> bool:
    import numpy as np

    from tif1.core_utils.json_utils import DictionaryChannel

    if sorted(a) != sorted(b):
        return False
    for lap, tel in a.items():
        if list(tel) != list(b[lap]):
            return False
        for key, value in tel.items():
            other = b[lap][key]
            if isinstance(value, np.ndarray):
                if value.tobytes() != other.tobytes():
                    return False
            elif isinstance(value, DictionaryChannel):
                if value.tolist() != other.tolist():
                    return False
            elif value != other:
                return False
    return True


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache", required=True)
    parser.add_argument("--reps", type=int, default=15)
    parser.add_argument("--procs", type=int, default=4)
    args = parser.parse_args()

    import paros_p5_encode as enc
    import tif1_native

    from tif1.core_utils import columnar_telemetry as ct
    from tif1.core_utils import json_utils
    from tif1.core_utils.json_utils import DictionaryChannel

    native = json_utils.NATIVE_TEL_DECODE_FILE
    if native is None:
        raise SystemExit("no tel_decode_file")
    print(f"tif1_native {tif1_native.__version__} from {tif1_native.__file__}", flush=True)
    for session in ("Race", "Qualifying"):
        enc.SESSIONS = (session,)
        drivers = enc._drivers(args.cache, session)
        with ProcessPoolExecutor(args.procs) as pool:
            parts = list(pool.map(_encode, [(args.cache, session, d) for d in drivers]))
        arms = {arm: {k: v for p in parts for k, v in p[arm].items()} for arm in ("A", "AB")}
        bodies = {
            arm: {k: ct._decompress(v) for k, v in files.items()} for arm, files in arms.items()
        }
        # the check: the native decode equals the numpy twins on every file
        saved = {
            name: getattr(json_utils, name)
            for name in dir(json_utils)
            if name.startswith("NATIVE_TEL_")
        }
        for arm, files in arms.items():
            for name, blob in files.items():
                want_native = native(bodies[arm][name], DictionaryChannel)
                for kernel in saved:
                    setattr(json_utils, kernel, None)
                try:
                    want_twins = ct.decode_driver_file(blob)
                finally:
                    for kernel, value in saved.items():
                        setattr(json_utils, kernel, value)
                if not _same(want_native, want_twins):
                    raise SystemExit(f"{session} {arm} {name}: native differs from the numpy twins")
        names = sorted(arms["A"])
        best = {arm: dict.fromkeys(names, float("inf")) for arm in ("A", "A2", "AB")}
        for rep in range(args.reps):
            order = ("A", "AB", "A2") if rep % 2 == 0 else ("AB", "A2", "A")
            for name in names:
                for arm in order:
                    body = bodies["A" if arm == "A2" else arm][name]
                    t0 = time.perf_counter()
                    native(body, DictionaryChannel)
                    best[arm][name] = min(best[arm][name], time.perf_counter() - t0)
        total = {arm: sum(v.values()) * 1000 for arm, v in best.items()}
        slower = sum(best["AB"][n] > best["A"][n] for n in names)
        size = {arm: sum(map(len, arms[arm].values())) for arm in ("A", "AB")}
        print(
            f"{session}: {len(names)} files, bytes A {size['A']} AB {size['AB']}; "
            f"tel_decode_file best sum A {total['A']:.1f} ms, A again {total['A2']:.1f} ms, "
            f"AB {total['AB']:.1f} ms ({100 * (total['AB'] / total['A'] - 1):+.2f}%, "
            f"A/A {100 * (total['A2'] / total['A'] - 1):+.2f}%); AB slower in {slower}/{len(names)} files; "
            f"native equals the numpy twins on every file",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())

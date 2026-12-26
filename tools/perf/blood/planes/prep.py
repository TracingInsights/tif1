"""Encode the `tel.v3` files of the 2025 Bahrain race from the warm cache, one pickle per driver.

    PYTHONPATH=src $R/venv5/bin/python tools/perf/blood/planes/prep.py --cache $R/cache/warm --out $C/out/race

Each pickle is `{"<driver>/<first lap>": file bytes}`, the output of the tree's own encoder. A driver
that is there already is skipped, so a run that was stopped goes on.
"""

import argparse
import pickle
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))


def encode(job):
    import paros_p5_encode as enc

    from tif1.core_utils import columnar_telemetry as ct

    cache, session, out, driver = job
    start = time.perf_counter()
    laps = enc._decoded(enc._driver_laps(cache, session, driver))
    files = {f"{driver}/{name}": body for name, body in ct.encode_driver_files(laps).items()}
    part = Path(out) / f"{driver}.part"
    part.write_bytes(pickle.dumps(files))
    part.rename(Path(out) / f"{driver}.pkl")
    return driver, len(files), time.perf_counter() - start


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--session", default="Race")
    parser.add_argument("--procs", type=int, default=2)
    args = parser.parse_args()
    import paros_p5_encode as enc

    Path(args.out).mkdir(parents=True, exist_ok=True)
    drivers = [
        d
        for d in enc._drivers(args.cache, args.session)
        if not (Path(args.out) / f"{d}.pkl").exists()
    ]
    with ProcessPoolExecutor(args.procs) as pool:
        for driver, count, spent in pool.map(
            encode, [(args.cache, args.session, args.out, d) for d in drivers]
        ):
            print(f"{driver}: {count} files, {spent:.1f} s", flush=True)

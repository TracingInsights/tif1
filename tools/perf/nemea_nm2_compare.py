"""NM2: digests of every driver's merged telemetry, read in several orders, for two trees.

Usage: TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true python tools/perf/nemea_nm2_compare.py \
    <control src> <candidate src>
"""

import hashlib
import json
import os
import subprocess
import sys


def digest(frame) -> str:
    import pandas as pd

    head = repr((type(frame).__name__, list(frame.columns), [str(d) for d in frame.dtypes]))
    rows = pd.util.hash_pandas_object(pd.DataFrame(frame), index=True).to_numpy().tobytes()
    return hashlib.sha256(head.encode() + rows).hexdigest()[:16] + f":{len(frame)}"


def child() -> None:
    import tif1

    out: dict[str, str] = {}
    for ident in ("R", "Q"):
        for order in ("forward", "reverse", "skip", "twice", "after_load"):
            session = tif1.get_session(2025, 4, ident, lib="pandas")
            if order == "after_load":
                session.load()
            laps = session.laps
            drivers = list(laps["Driver"].unique())
            if order == "reverse":
                drivers.reverse()
            elif order == "skip":
                drivers = [d for i, d in enumerate(drivers) if i % 5 != 3]
            held = []
            for driver in drivers:
                own = laps.pick_drivers(driver)
                held.append((driver, "all", own.telemetry))
                if order == "twice":
                    held.append((driver, "some", own.iloc[1::2].telemetry))
                    held.append((driver, "car_data", session.car_data[driver]))
            for driver, what, frame in held:  # hashed last: a shared buffer would show
                out[f"{ident}/{order}/{driver}/{what}"] = digest(frame)
    print(json.dumps(out))


def main() -> None:
    if sys.argv[1] == "--child":
        child()
        return
    answers = []
    for src in sys.argv[1:3]:
        env = dict(os.environ, PYTHONPATH=src)
        cmd = [sys.executable, __file__, "--child"]
        done = subprocess.run(cmd, env=env, capture_output=True, text=True, check=True)
        answers.append(json.loads(done.stdout.strip().splitlines()[-1]))
    control, candidate = answers
    differing = [k for k in control.keys() | candidate.keys() if control.get(k) != candidate.get(k)]
    print(f"{len(differing)} of {len(control)} frames differ", sorted(differing)[:10])


if __name__ == "__main__":
    main()

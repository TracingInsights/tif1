"""Real sessions loaded with the installed tif1, read from the CDN into an empty cache: counts per library.

A check of a release, in a fresh environment with nothing of this tree on `PYTHONPATH` (sandbox)::

    python3 -m venv $C/out/pypi && $C/out/pypi/bin/pip install -q --no-cache-dir tif1==0.13.0 tif1-native==0.4.1
    cd $C/out && $C/out/pypi/bin/python -I $C/tools/perf/pypi_check.py $C/out/pypi_cache

Each session loads on pandas, then on polars from the cache of the first. Both must give the same
laps, telemetry frames and rows. The times are single runs: no measurement.

Pitfall: name the versions. Right after an upload pip can still see the old index and install the release before.
"""

import os
import sys
import time
from importlib.metadata import version

os.environ["TIF1_CACHE_DIR"] = sys.argv[1]
os.environ.pop("TIF1_OFFLINE_MODE", None)

import tif1

SESSIONS = (
    (2019, "Monaco Grand Prix", "Race"),
    (2024, "Italian Grand Prix", "Qualifying"),
    (2026, "Abu Dhabi Grand Prix", "Race"),
)


def main() -> None:
    print("tif1", version("tif1"), "tif1-native", version("tif1-native"), tif1.__file__)
    wrong = 0
    for year, gp, name in SESSIONS:
        counts = {}
        for lib in ("pandas", "polars"):
            start = time.perf_counter()
            session = tif1.get_session(year, gp, name, lib=lib)
            session.load()
            frames = session.fetch_all_laps_telemetry()
            counts[lib] = (
                len(session.laps),
                len(session.results),
                len(frames),
                sum(len(frame) for frame in frames.values()),
            )
            print(year, gp, name, lib, "laps, results, frames, rows:", *counts[lib], end="  ")
            print(f"{time.perf_counter() - start:.2f} s", flush=True)
        wrong += counts["pandas"] != counts["polars"] or 0 in counts["pandas"]
    print("all equal" if not wrong else f"{wrong} sessions differ or are empty")
    raise SystemExit(wrong > 0)


if __name__ == "__main__":
    main()

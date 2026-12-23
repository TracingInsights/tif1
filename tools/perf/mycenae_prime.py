"""Prime a benchmark cache: sessions named on the command line, one backend per call.

Usage: TIF1_CACHE_DIR=... PYTHONPATH=<tree>/src python tools/perf/mycenae_prime.py LIB YEAR:ROUND:ID[:notel] ...
"""

import sys
import time

import tif1

lib = sys.argv[1]
for spec in sys.argv[2:]:
    year, rnd, ident, *rest = spec.split(":")
    t = time.perf_counter()
    session = tif1.get_session(int(year), int(rnd), ident, lib=lib)
    session.load(telemetry=False)
    laps, results = session.laps, session.results
    session.track_status, session.session_info, session.t0_date  # noqa: B018
    n = 0
    if not rest:
        n = len(session.fetch_all_laps_telemetry())
    print(lib, spec, len(laps), len(results), n, f"{time.perf_counter() - t:.1f}s", flush=True)

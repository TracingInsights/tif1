"""How often a polars session hangs while the background writer stores a lap it just read.

PYTHONPATH=<tree>/src TIF1_CACHE_DIR=<private copy of the cache> python hang_loop.py [rounds]

Each round takes a new session, empties the stored polars rows and reads one lap of two drivers. The
rows are written by a thread while the script goes on. A round that takes 10 s is a hang: exit code 1.
Never run it on the shared cache: it deletes the stored frames.
"""

import faulthandler
import sys

import tif1
from tif1.cache import get_cache

rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 400
print(tif1.__file__)
for i in range(rounds):
    faulthandler.dump_traceback_later(10, exit=True)
    print(f"round {i}", flush=True)
    cache = get_cache()
    cache.flush()
    with cache._sqlite_lock:
        cache.conn.execute("DELETE FROM telemetry_frames_pl_ipc")
        cache.conn.commit()
    session = tif1.get_session(2025, "Bahrain Grand Prix", "Race", lib="polars")
    lap = 2 + i % 30
    for driver in ("TSU", "DOO"):
        rows = session.laps.pick_laps(lap).pick_drivers(driver).telemetry.height
faulthandler.cancel_dump_traceback_later()
print("no hang")

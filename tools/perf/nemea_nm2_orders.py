"""NM2: how often does a loop over ``session.drivers`` follow the laps' order?

``Cache._walked_driver_row`` reads ahead only after ``_ROW_WALK_MIN_STEPS`` drivers in a row
followed the order in which the laps list them. For each cached session this replays its rules on
the two orders (no telemetry is read) and prints how many drivers a loop over ``session.drivers``
and a loop over ``laps["Driver"].unique()`` would read in windows.

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_nm2_orders.py
"""

import tif1
from tif1.cache import _ROW_WALK_MIN_STEPS

SESSIONS = [
    *((2025, rnd, "R") for rnd in range(1, 9)),
    (2025, 4, "Q"),
    (2025, 4, "FP2"),
    (2025, 2, "S"),
]
WINDOW = 4


def replay(loop: list[str], order: list[str]) -> tuple[int, int, int]:
    """``(windows, rows used from a window, rows read ahead and dropped)`` of a loop."""
    held: set[str] = set()
    last, steps, windows, used, dropped = None, 0, 0, 0, 0
    for driver in loop:
        if driver not in order:
            continue
        if last is None:
            last = driver
            continue
        at = order.index(driver)
        hit = driver in held
        follows = hit or (at > 0 and order[at - 1] == last)
        last, steps = driver, steps + 1 if follows else 0
        if hit:
            held.discard(driver)
            used += 1
            continue
        dropped += len(held)
        held = set()
        window = order[at : at + WINDOW]
        if steps >= _ROW_WALK_MIN_STEPS and len(window) > 1:
            held = set(window[1:])
            windows += 1
            used += 1
    return windows, used, dropped + len(held)


def main() -> None:
    for year, rnd, name in SESSIONS:
        try:
            session = tif1.get_session(year, rnd, name, lib="pandas")
            session.load(telemetry=False, weather=False, messages=False)
            order = [str(n) for n in session.laps["DriverNumber"].dropna().unique()]
            codes = [str(c) for c in session.laps["Driver"].dropna().unique()]
            drivers = [str(d) for d in session.drivers]
        except Exception as e:
            print(f"{year} {rnd} {name}: not cached ({type(e).__name__}: {e})")
            continue
        print(
            f"{year} {rnd} {name}: {len(order)} drivers, same order "
            f"{[d for d in drivers if d in order] == order}, laps alphabetical "
            f"{codes == sorted(codes)}, (windows, used, dropped) drivers "
            f"{replay(drivers, order)} laps {replay(order, order)}"
        )
        print("   drivers", *drivers, "\n   laps   ", *order)


if __name__ == "__main__":
    main()

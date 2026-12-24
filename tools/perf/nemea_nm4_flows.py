"""Fresh-process timings of loops that read single laps, then more laps (NM4).

    python tools/perf/nemea_nm4_flows.py <flow>              one run, with the tier reads
    python tools/perf/nemea_nm4_flows.py ab CONTROL_SRC CANDIDATE_SRC PAIRS flow,flow

Needs TIF1_CACHE_DIR and TIF1_OFFLINE_MODE=true. The A/B prints, per step, (control median,
candidate median, pairs the candidate won). `payloads` and `rows` count the single-lap
payload reads and the driver rows read: they do not depend on the load of the machine.
"""

import json
import os
import resource
import statistics
import subprocess
import sys
import time


def _telemetry(laps) -> int:
    return sum(len(lap.get_telemetry()) for _, lap in laps.iterlaps())


def child(flow: str) -> dict:
    """Run one flow in this process."""
    import tif1
    from tif1.cache import get_cache

    out: dict = {}
    session = tif1.get_session(2025, 4, "Q" if flow == "q_all" else "R", lib="pandas")
    session.load()
    counts = {"payloads": 0, "rows": 0}
    cache = get_cache()
    payload, rows = cache.get_telemetry, cache.stream_telemetry_frame_rows

    def counted_payload(*args):
        counts["payloads"] += 1
        return payload(*args)

    def counted_rows(year, gp, name, drivers, **kwargs):
        counts["rows"] += len(drivers)
        return rows(year, gp, name, drivers, **kwargs)

    cache.get_telemetry = counted_payload
    cache.stream_telemetry_frame_rows = counted_rows

    def step(name, fn) -> None:
        start = time.perf_counter()
        fn()
        out[name] = round((time.perf_counter() - start) * 1000, 1)

    def fastest(drivers) -> None:
        for driver in drivers:
            lap = session.laps.pick_drivers(driver).pick_fastest()
            if lap is not None:
                lap.get_car_data().add_distance()

    drivers = {"one": ["VER"], "two": ["VER", "NOR"], "then_loop": ["VER"], "then_tel": ["VER"]}
    if not flow.startswith(("loop_", "quick_")):
        step("fastest", lambda: fastest(drivers.get(flow, session.drivers)))
    if flow in ("then_loop", "loop_ver"):
        step("loop", lambda: _telemetry(session.laps.pick_drivers("VER")))
    elif flow == "then_tel":
        step("driver_tel", lambda: session.laps.pick_drivers("VER").telemetry)
    elif flow in ("all_then_loop", "loop_all"):
        step("loop", lambda: _telemetry(session.laps))
    elif flow == "quick_all":
        step("loop", lambda: _telemetry(session.laps.pick_quicklaps()))
    elif flow == "two_each":
        step("lap10", lambda: _telemetry(session.laps.pick_laps(10)))
    out["flow"] = round(sum(out.values()), 1)
    out["rss_mb"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
    return {**out, **counts}


def compare(control: str, candidate: str, pairs: int, flows: list[str]) -> None:
    """Interleaved A/B: the arm order alternates per pair."""
    arms = {"control": control, "candidate": candidate}
    for flow in flows:
        runs: dict[str, list[dict]] = {name: [] for name in arms}
        for i in range(pairs):
            for arm in arms if i % 2 == 0 else reversed(arms):
                start = time.perf_counter()
                proc = subprocess.run(
                    [sys.executable, __file__, flow],
                    env=dict(os.environ, PYTHONPATH=arms[arm]),
                    capture_output=True,
                    text=True,
                    check=True,
                )
                run = json.loads(proc.stdout)
                run["wall"] = round((time.perf_counter() - start) * 1000, 1)
                runs[arm].append(run)
        table = {}
        for key in runs["control"][0]:
            old = [run[key] for run in runs["control"]]
            new = [run[key] for run in runs["candidate"]]
            won = sum(b < a for a, b in zip(old, new, strict=True))
            table[key] = (statistics.median(old), statistics.median(new), won)
        print(flow, table, flush=True)


if __name__ == "__main__":
    if sys.argv[1] == "ab":
        compare(sys.argv[2], sys.argv[3], int(sys.argv[4]), sys.argv[5].split(","))
    else:
        print(json.dumps(child(sys.argv[1])))

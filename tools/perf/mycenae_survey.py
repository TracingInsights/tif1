"""Mycenae survey: fresh-process timings of user flows the earlier rounds did not measure.

Each flow runs in its own interpreter, offline, on the cache in TIF1_CACHE_DIR
(prime it with mycenae_prime.py). A step prints its first and second call (ms):
the first carries imports and first-use costs, the second is the steady cost.

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/mycenae_survey.py [--lib pandas,polars] [--flows a,b]
"""

import argparse
import json
import os
import resource
import subprocess
import sys
import time

FLOWS = (
    "tel_methods",
    "lap_methods",
    "session_props",
    "ergast",
    "practice",
    "sprint",
    "multi",
    "charts",
    "async_load",
    "circuit",
    "driver_api",
)


def child(flow: str, lib: str) -> None:
    out: dict = {}
    t0 = time.perf_counter()

    def step(name, fn, twice=True):
        vals = []
        r = None
        for _ in range(2 if twice else 1):
            t = time.perf_counter()
            try:
                r = fn()
            except Exception as exc:  # a survey reports failures, it does not stop
                out[name] = f"{type(exc).__name__}: {str(exc)[:70]}"
                return None
            vals.append(round((time.perf_counter() - t) * 1000, 1))
        out[name] = vals if twice else vals[0]
        return r

    import tif1

    def session(rnd=4, ident="R"):
        return tif1.get_session(2025, rnd, ident, lib=lib)

    if flow == "tel_methods":
        s = session()
        step("load", lambda: s.load(), twice=False)
        laps = s.laps.pick_driver("VER")
        lap = step("pick_fastest", laps.pick_fastest)
        tel = step("lap.get_telemetry", lap.get_telemetry)
        step("lap.get_car_data", lap.get_car_data)
        step("lap.get_pos_data", lap.get_pos_data)
        step("laps.get_pos_data", laps.get_pos_data)
        step("laps.get_car_data", laps.get_car_data)
        car, pos = lap.get_car_data(), lap.get_pos_data()
        for name in (
            "add_distance",
            "add_relative_distance",
            "add_differential_distance",
            "integrate_distance",
            "calculate_differential_distance",
            "fill_missing",
            "add_driver_ahead",
            "calculate_driver_ahead",
            "add_track_status",
            "get_first_non_zero_time_index",
        ):
            step(name, getattr(tel, name))
        step("merge_channels", lambda: car.merge_channels(pos))
        step("resample_rule", lambda: car.resample_channels(rule="0.1s"))
        step("resample_ref", lambda: car.resample_channels(new_date_ref=pos["Date"]))
        step("slice_by_lap", lambda: tel.slice_by_lap(lap))
        step("session.car_data", lambda: s.car_data["1"])
        step("session.pos_data", lambda: s.pos_data["1"])
    elif flow == "lap_methods":
        s = session()
        step("load", lambda: s.load(), twice=False)
        laps = s.laps
        for name, args in (
            ("pick_driver", ("VER",)),
            ("pick_drivers", (["VER", "NOR"],)),
            ("pick_laps", (range(5, 20),)),
            ("pick_team", ("McLaren",)),
            ("pick_fastest", ()),
            ("pick_quicklaps", ()),
            ("pick_tyre", ("SOFT",)),
            ("pick_track_status", ("1",)),
            ("pick_wo_box", ()),
            ("pick_box_laps", ()),
            ("pick_not_deleted", ()),
            ("pick_accurate", ()),
            ("get_weather_data", ()),
        ):
            step(name, lambda n=name, a=args: getattr(laps, n)(*a))
        step("lap.get_weather_data", lambda: laps.pick_fastest().get_weather_data())
        step("iterlaps", lambda: sum(1 for _ in laps.iterlaps()))
        step("fastest_laps", lambda: s.get_fastest_laps(by_driver=True))
        step("fastest_laps_tels", lambda: s.get_fastest_laps_tels(by_driver=True))
    elif flow == "session_props":
        s = session()
        step("load", lambda: s.load(), twice=False)
        for name in (
            "drivers",
            "drivers_df",
            "results",
            "race_control_messages",
            "weather_data",
            "track_status",
            "session_status",
            "session_info",
            "t0_date",
            "total_laps",
            "session_start_time",
            "event",
            "pit_stops",
            "driver_standings",
            "constructor_standings",
        ):
            step(name, lambda n=name: getattr(s, n))
    elif flow == "ergast":
        from tif1.ergast import Ergast

        e = Ergast(result_type=lib if lib == "polars" else "pandas")
        for name, kw in (
            ("get_race_results", {"season": 2024, "round": 5}),
            ("get_race_results", {"season": 2024}),
            ("get_driver_standings", {"season": 2024}),
            ("get_lap_times", {"season": 2024, "round": 5}),
            ("get_pit_stops", {"season": 2024, "round": 5}),
        ):
            step(f"{name}:{len(kw)}", lambda n=name, k=kw: getattr(e, n)(**k))
    elif flow in ("practice", "sprint"):
        s = step("get_session", lambda: session(*((4, "FP2") if flow == "practice" else (2, "S"))))
        step("load", lambda: s.load(telemetry=False), twice=False)
        step("laps", lambda: s.laps)
        step("results", lambda: s.results)
        step("fastest", lambda: s.get_fastest_laps(by_driver=True))
    elif flow == "multi":
        for i, (r, k) in enumerate(((4, "R"), (4, "Q"), (4, "FP2"), (2, "S"))):
            s = step(f"get{i}", lambda r=r, k=k: session(r, k), twice=False)
            step(f"load{i}", lambda s=s: s.load(), twice=False)
            step(f"laps{i}", lambda s=s: s.laps, twice=False)
            step(f"results{i}", lambda s=s: s.results, twice=False)
        r1, r2 = session(4, "R"), session(4, "Q")
        step("reopen_laps", lambda: (r1.laps, r2.laps), twice=False)
        step("all_tel_R", r1.fetch_all_laps_telemetry, twice=False)
        step("all_tel_Q", r2.fetch_all_laps_telemetry, twice=False)
    elif flow == "charts":
        import matplotlib as mpl

        mpl.use("Agg")
        charts = step("import_charts", lambda: __import__("tif1.charts", fromlist=["x"]))
        s = session()
        step("load", lambda: s.load(), twice=False)
        out["names"] = [n for n in dir(charts) if n.startswith("plot")]
        for name in out["names"]:
            step(name, lambda n=name: getattr(charts, n)(2025, 4, "R"))
    elif flow == "async_load":
        import asyncio

        async def main():
            s = await tif1.get_session(2025, 4, "R", lib=lib).load_async() or None
            return s

        step("load_async", lambda: asyncio.run(main()))
    elif flow == "circuit":
        s = session()
        step("circuit_info", s.get_circuit_info)
    elif flow == "driver_api":
        s = session()
        d = step("get_driver", lambda: s.get_driver("VER"))
        step("driver.laps", lambda: d.laps)
        step("driver.get_lap", lambda: d.get_lap(10))
        step("driver.fastest", d.get_fastest_lap)
        step("driver.fastest_tel", d.get_fastest_lap_tel)
    out["total"] = round((time.perf_counter() - t0) * 1000)
    out["rss_mb"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
    out["mods"] = [
        m for m in ("pandas", "polars", "numpy", "pyarrow", "niquests") if m in sys.modules
    ]
    print("@@" + json.dumps(out))


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--child", nargs=2)
    p.add_argument("--lib", default="pandas,polars")
    p.add_argument("--flows", default=",".join(FLOWS))
    a = p.parse_args()
    if a.child:
        child(*a.child)
        return
    for flow in a.flows.split(","):
        for lib in a.lib.split(","):
            t = time.perf_counter()
            r = subprocess.run(
                [sys.executable, __file__, "--child", flow, lib],
                check=False,
                capture_output=True,
                text=True,
                env=os.environ,
                timeout=60,
            )
            wall = round((time.perf_counter() - t) * 1000)
            line = next((x[2:] for x in r.stdout.splitlines() if x.startswith("@@")), None)
            print(f"{flow:14}{lib:7} wall={wall} {line or 'FAILED ' + r.stderr[-300:]}", flush=True)


if __name__ == "__main__":
    main()

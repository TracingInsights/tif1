"""Nemea survey: fresh-process timings of analysis flows no earlier round measured.

Each flow runs in its own interpreter, offline, on the cache in TIF1_CACHE_DIR (primed
with mycenae_prime.py). A step prints its first and second call in ms.

Usage: PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true \
    python tools/perf/nemea_survey.py [--lib pandas,polars] [--flows a,b] [--profile]
"""

import argparse
import cProfile
import json
import os
import pickle
import pstats
import resource
import subprocess
import sys
import time

FLOWS = (
    "driver_loop",
    "lap_tel_loop",
    "quali",
    "season_warm",
    "frame_ops",
    "pickle",
    "events",
    "old",
    "utils",
    "display",
    "style",
    "results_loop",
    "car_data_all",
    "practice_tel",
)


def child(flow: str, lib: str) -> None:
    out: dict = {}
    t0 = time.perf_counter()

    def step(name, fn, twice=True):
        vals, r = [], None
        for _ in range(2 if twice else 1):
            t = time.perf_counter()
            try:
                r = fn()
            except Exception as exc:  # a survey reports failures, it does not stop
                out[name] = f"{type(exc).__name__}: {str(exc)[:90]}"
                return None
            vals.append(round((time.perf_counter() - t) * 1000, 1))
        out[name] = vals if twice else vals[0]
        return r

    import tif1

    def session(rnd=4, ident="R", year=2025):
        return tif1.get_session(year, rnd, ident, lib=lib)

    if flow == "driver_loop":
        s = step("get_session", session, twice=False)
        step("load", s.load, twice=False)

        def loop():
            n = 0
            for d in s.drivers:
                laps = s.laps.pick_drivers(d)
                if not len(laps):
                    continue
                lap = laps.pick_fastest()
                if lap is None:
                    continue
                n += len(lap.get_car_data().add_distance())
            return n

        def loop_tel():
            n = 0
            for d in s.drivers:
                lap = s.laps.pick_drivers(d).pick_fastest()
                if lap is not None:
                    n += len(lap.get_telemetry())
            return n

        step("fastest_car_data_each_driver", loop)
        step("fastest_telemetry_each_driver", loop_tel)
    elif flow == "lap_tel_loop":
        s = session()
        step("load", s.load, twice=False)
        laps = s.laps.pick_drivers("VER")
        step("get_telemetry_every_lap", lambda: [x.get_telemetry() for _, x in laps.iterlaps()])
        step(
            "car_data_distance_every_lap",
            lambda: [x.get_car_data().add_distance() for _, x in laps.iterlaps()],
        )
        step("weather_every_lap", lambda: [x.get_weather_data() for _, x in laps.iterlaps()])
    elif flow == "quali":
        s = session(4, "Q")
        step("load", s.load, twice=False)
        qs = step("split", lambda: s.laps.split_qualifying_sessions())
        step("fastest_per_segment", lambda: [q.pick_fastest() for q in qs if q is not None])
        step("results", lambda: s.results)
        step("grid_loop", lambda: [s.laps.pick_drivers(d).pick_fastest() for d in s.drivers])
        step("quicklaps", lambda: s.laps.pick_quicklaps())
    elif flow == "season_warm":
        for r in range(1, 9):

            def one(r=r):
                s = session(r)
                s.load(telemetry=False)
                return len(s.laps), len(s.results)

            step(f"race{r}", one)
    elif flow == "frame_ops":
        s = session()
        step("load", lambda: s.load(telemetry=False), twice=False)
        laps = s.laps
        if lib == "pandas":
            import pandas as pd

            raw = pd.DataFrame(laps)
            for tag, f in (("laps", laps), ("raw", raw)):
                step(f"{tag}.groupby_agg", lambda f=f: f.groupby("Driver")["LapTime"].median())
                step(
                    f"{tag}.groupby_apply",
                    lambda f=f: f.groupby(["Driver", "Stint"])["LapNumber"].count(),
                )
                step(f"{tag}.groupby_iter", lambda f=f: [len(g) for _, g in f.groupby("Driver")])
                step(f"{tag}.mask", lambda f=f: f[f["Compound"] == "SOFT"])
                step(
                    f"{tag}.loc_loop",
                    lambda f=f: [f.loc[f["Driver"] == d] for d in f["Driver"].unique()],
                )
                step(f"{tag}.iterrows", lambda f=f: sum(1 for _ in f.iterrows()))
                step(f"{tag}.iloc_loop", lambda f=f: [f.iloc[i] for i in range(200)])
                step(
                    f"{tag}.copy_sort",
                    lambda f=f: f.copy().sort_values("LapTime").reset_index(drop=True),
                )
                step(f"{tag}.concat", lambda f=f: pd.concat([f, f]))
                step(f"{tag}.setitem", lambda f=f: f.assign(S=f["LapTime"].dt.total_seconds()))
        else:
            step(
                "group_by",
                lambda: laps.group_by("Driver").agg(__import__("polars").col("LapTime").median()),
            )
            step("to_pandas", lambda: laps.to_pandas())
            step("filter", lambda: laps.filter(__import__("polars").col("Compound") == "SOFT"))
    elif flow == "pickle":
        s = session()
        step("load", s.load, twice=False)
        laps = s.laps
        lap = laps.pick_drivers("VER").pick_fastest()
        tel = lap.get_telemetry()
        for name, obj in (("laps", laps), ("lap", lap), ("tel", tel), ("session", s)):
            blob = step(f"dumps_{name}", lambda o=obj: pickle.dumps(o, -1))
            if blob:
                out[f"size_{name}"] = len(blob)
                step(f"loads_{name}", lambda b=blob: pickle.loads(b))
    elif flow == "events":
        step("schedule_2025", lambda: tif1.get_event_schedule(2025))
        step("schedule_2010", lambda: tif1.get_event_schedule(2010))
        step("event_name", lambda: tif1.get_event(2025, "Monaco"))
        step("event_fuzzy", lambda: tif1.get_event(2025, "Silverstne"))
        step("event_round", lambda: tif1.get_event(2025, 7))
        step("all_years", lambda: [tif1.get_event_schedule(y) for y in range(2018, 2026)])
        step("sessions", lambda: [tif1.get_sessions(2025, e) for e in tif1.get_events(2025)[:10]])
    elif flow == "old":
        s = step("get_session", lambda: session(6, "R", 1998))
        step("load", s.load, twice=False)
        step("laps", lambda: s.laps, twice=False)
        step("results", lambda: s.results, twice=False)
        s = step("get_session_2010", lambda: session(14, "R", 2010))
        step("laps_2010", lambda: s.laps, twice=False)
    elif flow == "utils":
        s = session()
        step("load", s.load, twice=False)
        a = s.laps.pick_drivers("VER").pick_fastest()
        b = s.laps.pick_drivers("NOR").pick_fastest()
        from tif1 import utils

        step("delta_time", lambda: utils.delta_time(a, b))
        step("circuit_info", s.get_circuit_info)
        step("to_timedelta", lambda: [utils.to_timedelta("1:23.456") for _ in range(1000)])
        step(
            "to_datetime",
            lambda: [utils.to_datetime("2020-01-01T10:11:12.123") for _ in range(1000)],
        )
    elif flow == "display":
        s = session()
        step("load", s.load, twice=False)
        laps = s.laps
        lap = laps.pick_drivers("VER").pick_fastest()
        tel = lap.get_telemetry()
        res = s.results
        for name, o in (
            ("laps", laps),
            ("lap", lap),
            ("tel", tel),
            ("results", res),
            ("session", s),
        ):
            step(f"repr_{name}", lambda o=o: repr(o))
            step(f"html_{name}", lambda o=o: o._repr_html_())
        step("info", lambda: s.event)
    elif flow == "style":
        import matplotlib as mpl

        mpl.use("Agg")
        s = session()
        step("load", lambda: s.load(telemetry=False), twice=False)
        from tif1 import plotting as p

        step("setup_mpl", p.setup_mpl)
        ds = ["VER", "NOR", "LEC", "HAM", "RUS", "PIA"]
        step("driver_color", lambda: [p.get_driver_color(d, session=s) for d in ds])
        step(
            "driver_style",
            lambda: [p.get_driver_style(d, ["color", "linestyle"], session=s) for d in ds],
        )
        step("team_color", lambda: p.get_team_color("McLaren", session=s))
        step("compound_mapping", lambda: p.get_compound_mapping(session=s))
        step("driver_color_mapping", lambda: p.get_driver_color_mapping(session=s))
    elif flow == "results_loop":
        s = session()
        step("load", lambda: s.load(telemetry=False), twice=False)
        step("get_driver_all", lambda: [s.get_driver(d)["Abbreviation"] for d in s.drivers])
        step("results_iter", lambda: [r["Points"] for _, r in s.results.iterrows()])
        step("driver_laps_all", lambda: [len(s.get_driver(d).laps) for d in s.drivers])
        step("pick_team_all", lambda: [len(s.laps.pick_teams(t)) for t in s.results["TeamName"]])
    elif flow == "car_data_all":
        s = session()
        step("load", s.load, twice=False)
        step("car_data", lambda: [len(s.car_data[d]) for d in s.drivers])
        step("pos_data", lambda: [len(s.pos_data[d]) for d in s.drivers])
        step("driver_tel", lambda: [len(s.laps.pick_drivers(d).telemetry) for d in s.drivers[:6]])
        step("driver_get_telemetry", lambda: len(s.laps.pick_drivers("VER").get_telemetry()))
    elif flow == "practice_tel":
        s = session(4, "Q")
        step("load", s.load, twice=False)
        step("fastest_tels", lambda: s.get_fastest_laps_tels(by_driver=True))
        step("fastest_lap_tel", lambda: s.get_fastest_lap_tel())
        step("all_tel", s.fetch_all_laps_telemetry)
    out["total"] = round((time.perf_counter() - t0) * 1000)
    out["rss_mb"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
    out["mods"] = [
        m for m in ("pandas", "polars", "numpy", "pyarrow", "niquests", "scipy") if m in sys.modules
    ]
    print("@@" + json.dumps(out))


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--child", nargs=2)
    p.add_argument("--lib", default="pandas,polars")
    p.add_argument("--flows", default=",".join(FLOWS))
    p.add_argument("--profile", action="store_true", help="print the top functions of each flow")
    a = p.parse_args()
    if a.child:
        if a.profile:
            prof = cProfile.Profile()
            prof.runcall(child, *a.child)
            pstats.Stats(prof, stream=sys.stdout).sort_stats("cumtime").print_stats(45)
        else:
            child(*a.child)
        return
    for flow in a.flows.split(","):
        for lib in a.lib.split(","):
            t = time.perf_counter()
            cmd = [sys.executable, __file__, "--child", flow, lib]
            r = subprocess.run(
                cmd + (["--profile"] if a.profile else []),
                check=False,
                capture_output=True,
                text=True,
                env=os.environ,
                timeout=90,
            )
            wall = round((time.perf_counter() - t) * 1000)
            line = next((x[2:] for x in r.stdout.splitlines() if x.startswith("@@")), None)
            print(f"{flow:14}{lib:7} wall={wall} {line or 'FAILED ' + r.stderr[-300:]}", flush=True)
            if a.profile:
                print(r.stdout)


if __name__ == "__main__":
    main()

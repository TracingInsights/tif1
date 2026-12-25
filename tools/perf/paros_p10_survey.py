"""Paros P10 survey: public calls and scripts that no earlier round timed.

What it does: each flow runs in its own interpreter and prints, per step, the first and the
second call in ms, a short signature of the answer (type, shape, CRC of the repr), the peak
memory and the heavy modules that were imported. A failing step prints its exception and the
flow goes on: a survey reports failures.

- Warm flows (`jupyter`, `assets`, `plot_names`, `event_api`, `cache_api`, `circuit`,
  `session_misc`, `ergast_misc`, `loop10`, `threads_seq`, `threads_par`) run offline on the cache
  in TIF1_CACHE_DIR, which must hold 2025 Bahrain race and qualifying with telemetry and the
  sessions of `mycenae_prime.py`.
- Cold flows (`cold_practice`, `cold_sprint`, `cold_testing`, `cold_wet`) download from the real
  CDN into an empty cache below `--cold-dir`, at most 8 requests at a time, without look-ahead
  and without Jolpica. Each one runs twice: the second process reads the cache the first one
  wrote, offline, and the two sets of signatures are compared (`DIFF` lines).
- `--examples DIR` runs every script of a folder (the repository's `examples/`) on an empty
  cache and again on the cache it wrote, with a throwaway HOME and working directory, and prints
  the two walls, the exit codes and the error lines. It needs the network.
- `cli` times the commands of `python -m tif1.cli` that C7 and Q20 did not time.

How to run (sandbox, from the tree):

    PYTHONPATH=src TIF1_CACHE_DIR=<copy of the warm cache> TIF1_OFFLINE_MODE=true \
        python tools/perf/paros_p10_survey.py --flows jupyter,assets --lib pandas,polars
    python tools/perf/paros_p10_survey.py --flows cold_practice --cold-dir out/cold

Pitfalls: `cache_api` switches the process to a temporary cache directory, so it is the last
thing its process does. `P10_TRACE=1` prints tif1's debug log of each flow (which CDN was tried,
404 answers, retries) with the ms since the start of the process; the logging slows the flow. Never run `cache_api` with a `Cache.clear_cache()` that has no directory
on a shared cache. The cold flows need the network and are not A/B timings: the CDN decides
most of their time. `loop10` reads the two sessions that have telemetry five times each; it
shows growth of memory, not ten different sessions. A signature holds a CRC of a repr, so it
changes with pandas' and polars' print formats.
"""

import argparse
import cProfile
import gc
import importlib
import json
import os
import pstats
import resource
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import zlib
from pathlib import Path

WARM = (
    "testing_lookup",
    "jupyter",
    "assets",
    "plot_names",
    "event_api",
    "circuit",
    "session_misc",
    "ergast_misc",
    "cache_api",
    "loop10",
    "threads_seq",
    "threads_par",
)
COLD = ("cold_practice", "cold_sprint", "cold_testing", "cold_wet")
FLOWS = (*WARM, *COLD, "cli")
CLI = (
    ("version",),
    ("cache-info",),
    ("events", "2025"),
    ("sessions", "2025", "Bahrain Grand Prix"),
    ("standings", "2024"),
    ("debug", "2025", "Bahrain Grand Prix", "Race"),
    ("--help",),
)


def _rss_mb() -> int:
    with open("/proc/self/statm", encoding="utf-8") as fh:
        return int(fh.read().split()[1]) * os.sysconf("SC_PAGE_SIZE") // 2**20


def _sig(value) -> str:
    shape = getattr(value, "shape", None)
    if shape is None:
        try:
            shape = len(value)
        except TypeError:
            shape = ""
    text = repr(value)
    if " at 0x" in text:  # an object without a repr of its own
        text = type(value).__name__
    return f"{type(value).__name__}:{shape}:{zlib.crc32(text.encode()):08x}"


def child(flow: str, lib: str) -> None:
    out: dict = {"sig": {}}
    t0 = time.perf_counter()

    def step(name, fn, twice=True):
        vals, r = [], None
        for _ in range(2 if twice else 1):
            t = time.perf_counter()
            try:
                r = fn()
            except Exception as exc:  # a survey reports failures, it does not stop
                out[name] = f"{type(exc).__name__}: {str(exc)[:160]}"
                return None
            vals.append(round((time.perf_counter() - t) * 1000, 2))
        out[name] = vals if twice else vals[0]
        try:
            out["sig"][name] = _sig(r)
        except Exception as exc:
            out["sig"][name] = f"repr failed: {type(exc).__name__}: {str(exc)[:120]}"
        return r

    import tif1

    if os.environ.get("P10_TRACE"):  # every fetch decision of tif1, with ms since the start
        import logging

        logging.basicConfig(
            level=logging.DEBUG, format="TRACE %(relativeCreated)d %(name)s %(message)s"
        )
        tif1.setup_logging(logging.DEBUG)

    def session(rnd=4, ident="R", year=2025):
        return tif1.get_session(year, rnd, ident, lib=lib)

    if flow == "testing_lookup":  # the A/B of the P10 fix: the lookup alone, lib from TIF1_LIB
        os.environ["TIF1_LIB"] = lib
        from tif1.config import get_config

        get_config().set("lib", lib)
        s = step("get_testing_session", lambda: tif1.get_testing_session(2025, 1, 2), twice=False)
        out["lib_of_session"] = getattr(s, "lib", None)
        step("get_testing_session_2", lambda: tif1.get_testing_session(2025, 1, 3), twice=False)
        step("get_testing_event", lambda: tif1.get_testing_event(2025, 1), twice=False)
    elif flow == "jupyter":
        s = session()
        step("load", s.load, twice=False)
        laps = s.laps
        lap = laps.pick_drivers("VER").pick_fastest()
        tel = lap.get_telemetry()
        d = s.get_driver("VER")
        had_pandas = "pandas" in sys.modules
        jup = step("import_jupyter", lambda: importlib.import_module("tif1.jupyter"), twice=False)
        out["jupyter_imported_pandas"] = "pandas" in sys.modules and not had_pandas
        step("enable_jupyter_display", jup.enable_jupyter_display)
        step("display_session_info", lambda: jup.display_session_info(s))
        step("display_driver_info", lambda: jup.display_driver_info(d))
        step("display_lap_info", lambda: jup.display_lap_info(lap))
        step("display_lap_info_get_lap", lambda: jup.display_lap_info(d.get_lap(10)))
        step("summary_laps", lambda: jup.display_dataframe_summary(laps))
        step("summary_tel", lambda: jup.display_dataframe_summary(tel))
        step("summary_results", lambda: jup.display_dataframe_summary(s.results))
    elif flow == "assets":
        import matplotlib as mpl

        mpl.use("Agg")
        import matplotlib.pyplot as plt

        from tif1 import assets, plotting

        s = session()
        step("load", lambda: s.load(telemetry=False), twice=False)
        step("available_car_years", assets.available_car_years)
        codes = step("available_team_codes", lambda: assets.available_team_codes(2025)) or []
        out["codes"] = list(codes)
        step("list_fonts", assets.list_fonts)
        step("load_car_image_all", lambda: [assets.load_car_image(2025, c).shape for c in codes])
        step(
            "load_tyre_image_all",
            lambda: [
                assets.load_tyre_image(c).shape
                for c in ("SOFT", "MEDIUM", "HARD", "INTERMEDIATE", "WET")
            ],
        )
        fastest = s.get_fastest_laps(by_driver=True)
        frame = fastest.to_pandas() if hasattr(fastest, "to_pandas") else fastest
        frame = frame.copy() if hasattr(frame, "copy") else frame
        try:
            frame["LapTimeDelta"] = (frame["LapTime"] - frame["LapTime"].min()).dt.total_seconds()
            frame["Team_code"] = [plotting.get_team_code(t, s) for t in frame["Team"]]
        except Exception as exc:
            out["frame"] = f"{type(exc).__name__}: {str(exc)[:160]}"
        step("get_team_code_all", lambda: [plotting.get_team_code(t, s) for t in frame["Team"]])

        def draw(save):
            fig, ax = plt.subplots(figsize=(12, 12))
            ax.barh(frame["Driver"], frame["LapTimeDelta"])
            assets.add_car_images(ax, frame, 2025)
            assets.add_tyre_images(ax, frame)
            if save:
                fig.savefig(os.devnull, format="png")
            plt.close(fig)
            return len(frame)

        step("fig_car_tyre_images", lambda: draw(False))
        step("fig_car_tyre_images_png", lambda: draw(True))
        fonts = assets.list_fonts()
        if fonts:
            step(
                "load_custom_font",
                lambda: plotting.load_custom_font(str(assets.font_path(fonts[0]))),
            )
    elif flow == "plot_names":
        import matplotlib as mpl

        mpl.use("Agg")
        import matplotlib.pyplot as plt

        from tif1 import plotting as p

        s = session()
        step("load", lambda: s.load(telemetry=False), twice=False)
        ds = ["VER", "NOR", "LEC", "HAM", "RUS", "PIA"]
        step("get_driver_abbreviation", lambda: [p.get_driver_abbreviation(d, s) for d in ds])
        step("get_driver_name", lambda: [p.get_driver_name(d, s) for d in ds])
        step("get_driver_name_fuzzy", lambda: p.get_driver_name("verstapen", s))
        step("get_team_name", lambda: p.get_team_name("mclaren", s))
        step("get_team_name_short", lambda: p.get_team_name("red bull", s, short=True))
        step("get_team_name_by_driver", lambda: [p.get_team_name_by_driver(d, s) for d in ds])
        step("get_driver_names_by_team", lambda: p.get_driver_names_by_team("ferrari", s))
        step(
            "get_driver_abbreviations_by_team",
            lambda: p.get_driver_abbreviations_by_team("ferrari", s),
        )
        step("list_driver_names", lambda: p.list_driver_names(s))
        step("list_driver_abbreviations", lambda: p.list_driver_abbreviations(s))
        step("list_team_names", lambda: p.list_team_names(s))
        step("list_team_names_short", lambda: p.list_team_names(s, short=True))
        step("list_compounds", lambda: p.list_compounds(s))
        step("get_compound_color", lambda: p.get_compound_color("SOFT", s))
        step("get_team_code", lambda: p.get_team_code("Red Bull Racing", s))
        step("team_code_mapping", lambda: p.team_code_mapping(2025))
        step("team_color_mapping", lambda: p.team_color_mapping(2025))
        step("get_plot_style", lambda: len(p.get_plot_style("dark")))
        step("get_plot_config", lambda: len(p.get_plot_config()))
        step("setup_mpl", p.setup_mpl)
        step("set_default_colormap", lambda: p.set_default_colormap("official"))
        step("apply_plot_style", lambda: p.apply_plot_style())

        def legend():
            fig, ax = plt.subplots()
            for d in ds:
                ax.plot([0, 1], [0, 1], label=d, **p.get_driver_style(d, ["color", "linestyle"], s))
            leg = p.add_sorted_driver_legend(ax, s)
            texts = [t.get_text() for t in leg.get_texts()]
            plt.close(fig)
            return texts

        step("add_sorted_driver_legend", legend)
        step(
            "override_team_constants",
            lambda: p.override_team_constants(
                "mclaren", s, short_name="MCL", official_color="#ff8000"
            ),
        )
        step("team_name_after_override", lambda: p.get_team_name("mclaren", s, short=True))
    elif flow == "event_api":
        ev = step("get_event", lambda: tif1.get_event(2025, 4))
        step("get_event_by_name", lambda: tif1.get_event_by_name(2025, "Bahrain Grand Prix"))
        step("get_event_by_round", lambda: tif1.get_event_by_round(2025, 4))
        step("get_events", lambda: tif1.get_events(2025))
        step("get_sessions", lambda: tif1.get_sessions(2025, "Chinese Grand Prix"))
        if ev is not None:
            step("event.get_session_name", lambda: [ev.get_session_name(i) for i in range(1, 6)])
            step("event.get_session_date", lambda: [ev.get_session_date(i) for i in range(1, 6)])
            step("event.get_session_date_utc", lambda: ev.get_session_date("R", utc=True))
            step("event.get_race", ev.get_race)
            step("event.get_qualifying", ev.get_qualifying)
            step("event.get_practice", lambda: ev.get_practice(2))
            step("event.get_sprint", ev.get_sprint)  # no sprint in Bahrain: an error is right
        sp = tif1.get_event(2025, 2)
        step("sprint_event.get_sprint", sp.get_sprint)
        step("sprint_event.get_sprint_qualifying", sp.get_sprint_qualifying)
        step("sprint_event.get_sprint_shootout", sp.get_sprint_shootout)
        step("get_testing_event", lambda: tif1.get_testing_event(2025, 1))
        step("get_testing_session", lambda: tif1.get_testing_session(2025, 1, 2))
        step(
            "get_testing_event_2026",
            lambda: [tif1.get_testing_event(2026, i)["EventName"] for i in (1, 2)],
        )
        step("get_events_remaining", lambda: tif1.get_events_remaining())
        step("schedule_polars", lambda: tif1.get_event_schedule(2025, lib="polars"))
        s = session()
        sev = step("session.event", lambda: s.event)
        if sev is not None:
            step("session.event.get_race", sev.get_race)
            step("session.event.get_session_date", lambda: sev.get_session_date("Q"))
            step("session.event.is_testing", sev.is_testing)
        step("session.date", lambda: s.date)
        step("session.name", lambda: (s.name, s.event_name, s.session_name))
    elif flow == "circuit":
        s = session()
        step("load", s.load, twice=False)
        info = step("get_circuit_info", s.get_circuit_info)
        lap = s.laps.pick_fastest()
        if info is not None:
            step("add_marker_distance", lambda: info.add_marker_distance(lap))
            step("corners", lambda: info.corners)
            step("rotation", lambda: info.rotation)
        q = session(4, "Q")
        step("get_circuit_info_Q_no_load", q.get_circuit_info, twice=False)
    elif flow == "session_misc":
        import asyncio

        s = session()
        step("load", s.load, twice=False)
        step("driver_list", lambda: s.driver_list)
        step("api_path", lambda: s.api_path)
        step("f1_api_support", lambda: s.f1_api_support)
        step(
            "fetch_driver_laps_parallel",
            lambda: {
                k: v.shape
                for k, v in asyncio.run(s.fetch_driver_laps_parallel(["VER", "NOR", "LEC"])).items()
            },
        )
        step("laps_async", lambda: asyncio.run(s.laps_async()))
        step(
            "get_fastest_laps_async", lambda: asyncio.run(s.get_fastest_laps_async(by_driver=True))
        )
        step("get_fastest_lap_tel_async", lambda: asyncio.run(s.get_fastest_lap_tel_async()))
        step(
            "get_fastest_laps_tels_async",
            lambda: asyncio.run(s.get_fastest_laps_tels_async(by_driver=True)),
        )
        tel = s.laps.pick_drivers("VER").pick_fastest().get_telemetry()
        step(
            "register_new_channel",
            lambda: type(tel).register_new_channel("P10Channel", "continuous", "linear"),
        )
        if lib == "polars":
            raw = tel.base_class_view  # a property: a plain pl.DataFrame, as a user's own frame
            step("f1.as_telemetry", lambda: raw.f1.as_telemetry(s, "VER"))
            res = s.results.base_class_view
            step("f1.as_results", lambda: res.f1.as_results(s))
        from tif1 import legacy

        step("legacy.inject_driver_ahead", lambda: len(legacy.inject_driver_ahead(s)))
        step(
            "fetch_all_async",
            lambda: len(asyncio.run(s.fetch_all_laps_telemetry_async())),
            twice=False,
        )
    elif flow == "ergast_misc":
        from tif1.ergast import Ergast
        from tif1.ergast import legacy as ergast_legacy

        e = Ergast(result_type=lib if lib == "polars" else "pandas")
        page = step(
            "race_results_limit5",
            lambda: e.get_race_results(season=2024, round=5, limit=5),
            twice=False,
        )
        if page is not None:
            nxt = step("get_next_result_page", page.get_next_result_page, twice=False)
            if nxt is not None:
                step("get_prev_result_page", nxt.get_prev_result_page, twice=False)
        step("get_qualifying_results", lambda: e.get_qualifying_results(season=2025, round=4))
        step("get_sprint_results", lambda: e.get_sprint_results(season=2025, round=2))
        step("get_race_schedule", lambda: e.get_race_schedule(season=2024))
        step("get_circuits", lambda: e.get_circuits(season=2024))
        step("get_driver_info", lambda: e.get_driver_info(season=2024, round=5))
        step("get_constructor_info", lambda: e.get_constructor_info(season=2024, round=5))
        step("tif1.get_driver_standings", lambda: tif1.get_driver_standings(2024))
        step("tif1.get_constructor_standings", lambda: tif1.get_constructor_standings(2024))
        step("legacy.fetch_results", lambda: len(ergast_legacy.fetch_results(2025, 4, "Race")))
        step("legacy.fetch_season", lambda: len(ergast_legacy.fetch_season(2024)))
    elif flow == "cache_api":
        from tif1 import Cache

        step("get_cache", tif1.get_cache)
        step("get_cache_info_before_enable", Cache.get_cache_info)
        step("get_config", tif1.get_config)
        s = session()
        step("load_in_disabled", lambda: _disabled_load(Cache, s), twice=False)
        tmp = tempfile.mkdtemp(prefix="p10cache")
        try:
            step("enable_cache_tmp", lambda: Cache.enable_cache(tmp))
            step("get_cache_info", Cache.get_cache_info)
            step("clear_cache_tmp", lambda: Cache.clear_cache(tmp))
            step("clear_cache_tmp_deep", lambda: Cache.clear_cache(tmp, deep=True))
            step("set_disabled", Cache.set_disabled)
            step("set_enabled", Cache.set_enabled)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
    elif flow == "loop10":
        rows = []
        for i in range(10):
            t = time.perf_counter()
            s = session(4, "R" if i % 2 == 0 else "Q")
            s.load()
            n = len(s.laps) + len(s.results)
            for d in s.drivers:
                dl = s.laps.pick_drivers(d)
                if len(dl):
                    n += len(dl.get_telemetry())
            rows.append((round((time.perf_counter() - t) * 1000), _rss_mb(), n))
            del s
        out["iter_ms_rss_rows"] = rows
        gc.collect()
        out["rss_after_gc"] = _rss_mb()
        out["gc_objects"] = len(gc.get_objects())
    elif flow in ("threads_seq", "threads_par"):
        specs = ((4, "R", True), (4, "Q", True), (2, "R", False), (2, "S", False))
        res: dict = {}

        def read(rnd, ident, tel):
            t = time.perf_counter()
            try:
                s = session(rnd, ident)
                s.load(telemetry=tel)
                n = [len(s.laps), len(s.results), _sig(s.laps.pick_fastest())]
                if tel:
                    n.extend(len(s.laps.pick_drivers(d).get_telemetry()) for d in s.drivers[:6])
                res[f"{rnd}{ident}"] = n
            except Exception as exc:
                res[f"{rnd}{ident}"] = f"{type(exc).__name__}: {str(exc)[:160]}"
            out[f"t_{rnd}{ident}"] = round((time.perf_counter() - t) * 1000)

        t = time.perf_counter()
        if flow == "threads_seq":
            for spec in specs:
                read(*spec)
        else:
            threads = [threading.Thread(target=read, args=spec) for spec in specs]
            for th in threads:
                th.start()
            for th in threads:
                th.join()
        out["all"] = round((time.perf_counter() - t) * 1000)
        out["sig"]["answers"] = json.dumps(res, sort_keys=True)
    elif flow in COLD:
        os.environ["TIF1_LIB"] = lib

        def one(tag, get, driver=None, tel=True):
            s = step(f"{tag}get_session", get, twice=False)
            if s is None:
                return None
            step(f"{tag}load", s.load, twice=False)
            step(f"{tag}laps", lambda: s.laps)
            step(f"{tag}results", lambda: s.results)
            step(f"{tag}weather", lambda: s.weather_data)
            step(f"{tag}rcm", lambda: s.race_control_messages)
            step(f"{tag}track_status", lambda: s.track_status)
            step(f"{tag}session_info", lambda: sorted(s.session_info))
            step(f"{tag}fastest_by_driver", lambda: s.get_fastest_laps(by_driver=True))
            if not tel:
                return s
            lap = step(f"{tag}pick_fastest", lambda: s.laps.pick_fastest())
            if lap is not None:
                step(f"{tag}fastest_tel", lap.get_telemetry)
                step(f"{tag}fastest_car_distance", lambda: lap.get_car_data().add_distance())
            if driver == "fastest" and lap is not None:  # a driver who drove in this session
                driver = str(lap["Driver"])
            if driver:
                step(f"{tag}driver_tel", lambda: s.laps.pick_drivers(driver).get_telemetry())
            return s

        if flow == "cold_practice":
            s = one("", lambda: session(4, "FP1"), "fastest")
            if s is not None:
                step("quicklaps", lambda: s.laps.pick_quicklaps())
                step("circuit_info", s.get_circuit_info)
        elif flow == "cold_sprint":
            sq = one("FP1.", lambda: session(2, "FP1"), tel=False)
            sq = one("SQ.", lambda: session(2, "SQ"))
            if sq is not None:
                step(
                    "SQ.split",
                    lambda: [
                        None if x is None else len(x) for x in sq.laps.split_qualifying_sessions()
                    ],
                )
            one("S.", lambda: session(2, "S"), "VER")
            one("Q.", lambda: session(2, "Q"), tel=False)
            one("R.", lambda: session(2, "R"), tel=False)
        elif flow == "cold_testing":
            step("testing_event", lambda: tif1.get_testing_event(2025, 1))
            s = one("", lambda: tif1.get_testing_session(2025, 1, 1), "VER")
            if s is not None:
                out["lib_of_session"] = s.lib
                step("name", lambda: (s.event_name, s.session_name, s.api_path))
        elif flow == "cold_wet":
            s = one("", lambda: tif1.get_session(2025, "British Grand Prix", "R", lib=lib), "NOR")
            if s is not None:
                step("inters", lambda: s.laps.pick_compounds(["INTERMEDIATE"]))
                step("wet_quicklaps", lambda: s.laps.pick_quicklaps())
                step("status_sc", lambda: s.laps.pick_track_status("4", "any"))
                step("lap_weather", lambda: s.laps.get_weather_data())
                step("total_laps", lambda: s.total_laps)
    out["total"] = round((time.perf_counter() - t0) * 1000)
    out["rss_mb"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024
    out["mods"] = [
        m
        for m in (
            "pandas",
            "polars",
            "numpy",
            "pyarrow",
            "niquests",
            "scipy",
            "matplotlib",
            "seaborn",
        )
        if m in sys.modules
    ]
    print("@@" + json.dumps(out, default=str))


def _disabled_load(cache_cls, session) -> int:
    with cache_cls.disabled():
        try:
            session.load(telemetry=False)
            return len(session.laps)
        except Exception as exc:  # offline and no cache: a DataNotFoundError is the right answer
            return -len(type(exc).__name__)


def _spawn(
    flow: str, lib: str, env: dict, profile: bool, timeout: int = 240
) -> tuple[int, dict | None, str]:
    cmd = [sys.executable, __file__, "--child", flow, lib] + (["--profile"] if profile else [])
    t = time.perf_counter()
    try:
        r = subprocess.run(
            cmd, check=False, capture_output=True, text=True, env=env, timeout=timeout
        )
    except subprocess.TimeoutExpired as exc:
        return round((time.perf_counter() - t) * 1000), None, f"timeout {exc.timeout}s"
    wall = round((time.perf_counter() - t) * 1000)
    line = next((x[2:] for x in r.stdout.splitlines() if x.startswith("@@")), None)
    rest = r.stderr[-600:] if line is None else ""
    if env.get("P10_TRACE"):
        rest += "\n".join(x[:230] for x in r.stderr.splitlines() if x.startswith("TRACE"))
    if profile:
        rest += r.stdout
    return wall, (json.loads(line) if line else None), rest


def _show(tag: str, lib: str, wall: int, data: dict | None, rest: str) -> None:
    if data is None:
        print(f"{tag:16}{lib:7} wall={wall} FAILED {rest}", flush=True)
        return
    sig = data.pop("sig", {})
    print(f"{tag:16}{lib:7} wall={wall} {json.dumps(data)}", flush=True)
    print(f"{'':16}{lib:7} sig {json.dumps(sig)}", flush=True)
    if rest:
        print(rest, flush=True)


def _cli(lib: str) -> None:
    env = dict(os.environ, TIF1_LIB=lib)
    for args in CLI:
        walls, tail = [], ""
        for _ in range(3):
            t = time.perf_counter()
            r = subprocess.run(
                [sys.executable, "-m", "tif1.cli", *args],
                check=False,
                capture_output=True,
                text=True,
                env=env,
                timeout=120,
            )
            walls.append(round((time.perf_counter() - t) * 1000))
            tail = f"exit={r.returncode} out={len(r.stdout)}b " + (
                r.stderr.strip()[-200:] if r.returncode else ""
            )
        print(f"cli {lib:7} {' '.join(args):40} ms={walls} {tail}", flush=True)


def _examples(folder: str, cold_dir: str) -> None:
    """Every script of `folder` twice: on an empty cache, then on the cache it wrote."""
    for script in sorted(Path(folder).glob("*.py")):
        work = Path(cold_dir) / f"example_{script.stem}"
        shutil.rmtree(work, ignore_errors=True)
        (work / "cache").mkdir(parents=True)
        env = dict(
            os.environ,
            HOME=str(work),
            TIF1_CACHE_DIR=str(work / "cache"),
            TIF1_MAX_CONCURRENT_REQUESTS="8",
            TIF1_TELEMETRY_PREFETCH_MAX_CONCURRENT_REQUESTS="8",
            TIF1_LAZY_TELEMETRY_LOOKAHEAD="0",
            TIF1_SESSION_LOOKAHEAD="false",
            TIF1_ERGAST_FALLBACK="false",
            MPLBACKEND="Agg",
        )
        env.pop("TIF1_OFFLINE_MODE", None)
        walls, notes = [], []
        for _ in range(2):
            t = time.perf_counter()
            try:
                r = subprocess.run(
                    [sys.executable, str(script.resolve())],
                    check=False,
                    capture_output=True,
                    text=True,
                    env=env,
                    cwd=work,
                    timeout=150,
                )
                err = [x for x in r.stderr.splitlines() if x.strip()]
                bad = [x for x in err if "Error" in x or "Traceback" in x or "WARNING" in x]
                notes.append(
                    f"exit={r.returncode} out={len(r.stdout)}b " + " | ".join(bad[-3:])[:300]
                )
            except subprocess.TimeoutExpired:
                notes.append("timeout 150s")
            walls.append(round((time.perf_counter() - t) * 1000))
        size = sum(f.stat().st_size for f in (work / "cache").rglob("*") if f.is_file())
        print(
            f"example {script.name:34} cold={walls[0]} warm={walls[1]} cache={size // 2**20}MB",
            flush=True,
        )
        for note in notes:
            print(f"        {note}", flush=True)
        shutil.rmtree(work, ignore_errors=True)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--child", nargs=2)
    p.add_argument("--lib", default="pandas,polars")
    p.add_argument("--flows", default=",".join(WARM))
    p.add_argument("--cold-dir", default="", help="folder for the empty caches of the cold flows")
    p.add_argument("--profile", action="store_true", help="print the top functions of each flow")
    p.add_argument("--examples", default="", help="folder of scripts to run cold, then warm")
    a = p.parse_args()
    if a.examples:
        if not a.cold_dir:
            sys.exit("--cold-dir is needed for --examples")
        _examples(a.examples, a.cold_dir)
        return
    if a.child:
        if a.profile:
            prof = cProfile.Profile()
            prof.runcall(child, *a.child)
            pstats.Stats(prof, stream=sys.stdout).sort_stats("cumtime").print_stats(40)
        else:
            child(*a.child)
        return
    for flow in a.flows.split(","):
        for lib in a.lib.split(","):
            if flow == "cli":
                _cli(lib)
            elif flow in COLD:
                if not a.cold_dir:
                    sys.exit("--cold-dir is needed for the cold flows")
                cache = Path(a.cold_dir) / f"{flow}_{lib}"
                shutil.rmtree(cache, ignore_errors=True)
                cache.mkdir(parents=True)
                env = dict(
                    os.environ,
                    TIF1_CACHE_DIR=str(cache),
                    TIF1_MAX_CONCURRENT_REQUESTS="8",
                    TIF1_TELEMETRY_PREFETCH_MAX_CONCURRENT_REQUESTS="8",
                    TIF1_LAZY_TELEMETRY_LOOKAHEAD="0",
                    TIF1_SESSION_LOOKAHEAD="false",
                    TIF1_ERGAST_FALLBACK="false",
                )
                env.pop("TIF1_OFFLINE_MODE", None)
                wall, cold, rest = _spawn(flow, lib, env, a.profile)
                cold_sig = dict((cold or {}).get("sig", {}))
                _show(flow + ":cold", lib, wall, cold, rest)
                size = sum(f.stat().st_size for f in cache.rglob("*") if f.is_file())
                wall, warm, rest = _spawn(flow, lib, dict(env, TIF1_OFFLINE_MODE="true"), False)
                warm_sig = dict((warm or {}).get("sig", {}))
                _show(flow + ":warm", lib, wall, warm, rest)
                diff = {
                    k: (v, warm_sig.get(k)) for k, v in cold_sig.items() if warm_sig.get(k) != v
                }
                print(
                    f"{flow:16}{lib:7} cache={size // 2**20}MB DIFF cold/warm: {json.dumps(diff)}",
                    flush=True,
                )
                shutil.rmtree(cache, ignore_errors=True)
            else:
                _show(flow, lib, *_spawn(flow, lib, dict(os.environ), a.profile))


if __name__ == "__main__":
    main()

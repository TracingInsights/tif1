"""Nemea NM10: cold (empty cache, live CDN) loops over drivers, request trace and A/B.

Each run is a fresh interpreter with its own empty cache directory (made under
``--tmp``, deleted afterwards). Workloads, 2025 Bahrain race unless noted:

- ``fastest_loop``: the car data of every driver's fastest lap (``pick_drivers(d).pick_fastest()``).
- ``fastest_loop_quali``: the same loop on the qualifying session.
- ``car_data_all``: ``session.car_data[d]`` for every driver of ``session.drivers``.
- ``merged4``: ``laps.pick_drivers(d).telemetry`` for VER, LEC, NOR, PIA (no driver order).
- ``fastest1`` / ``fastest2`` / ``fastest4``: the fastest lap of one, two or four named drivers.
- ``top2`` / ``top3``: the fastest laps of the first two or three of ``session.drivers`` (a loop
  that stops early).
- ``lap1_loop``: the car data of lap 1 of every driver.
- ``laps_loop``: ``lap.telemetry`` of every lap of VER.
- ``chart``: ``plot_speed_traces`` for the race, two drivers. ``chart_top2``: its default drivers
  (the first two). ``chart_downforce``: ``plot_downforce_levels``, every driver.
- ``circuit``: ``load(telemetry=False)`` then ``get_circuit_info()``.
- ``standings``: driver then constructor standings of 2024.

``--trace`` prints every HTTP request of one run (start, duration, client, thread, URL), the
number of files fetched twice and how long no request, one request or several were in flight.
``--digest`` prints a hash of the values each workload returned (parity of two trees).

Usage:
    python tools/perf/nemea_nm10_cold.py --src src --lib pandas --trace fastest_loop
    python tools/perf/nemea_nm10_cold.py --src src --control-src ../control/src --lib polars \
        --pairs 5 --out FILE fastest_loop car_data_all

Pitfalls: the network is shared, so read the pairs, not the medians alone. Do not run it on
the real cache. The CDN edge must hold the files: do one discarded run first.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

T0 = time.perf_counter()
NAMED = ("VER", "LEC", "NOR", "PIA")
LOG: list[tuple[float, float, str, str, str]] = []


def _now() -> float:
    return (time.perf_counter() - T0) * 1000


def _install_trace() -> None:
    from tif1 import first_wave, http_session

    def record(client, url, start, note):
        LOG.append((start, _now(), client, threading.current_thread().name, f"{url} {note}"))

    original = first_wave._StdlibClient.get_with_status

    def get_with_status(self, url, timeout):
        start, status = _now(), None
        try:
            status, body = original(self, url, timeout)
            return status, body
        finally:
            record("stdlib", url, start, status)

    first_wave._StdlibClient.get_with_status = get_with_status
    create = http_session._create_session

    def create_session():
        session = create()
        get = session.get

        def traced(url, **kwargs):
            start, status = _now(), None
            try:
                response = get(url, **kwargs)
                status = response.status_code  # resolves the lazy response
                return response
            finally:
                record("niquests", url, start, status)

        session.get = traced
        return session

    http_session._create_session = create_session


def _digest(value) -> str:
    """A hash of a frame's schema and values (either backend) or of ``repr``."""
    if hasattr(value, "write_ipc"):
        parts = [str(value.schema)] + [repr(value[c].to_list()) for c in value.columns]
        return hashlib.sha1("|".join(parts).encode()).hexdigest()[:12]
    if hasattr(value, "dtypes"):
        parts = [str(list(value.columns)), str(list(value.dtypes)), type(value).__name__]
        parts += [repr(value[c].tolist()) for c in value.columns]
        return hashlib.sha1("|".join(parts).encode()).hexdigest()[:12]
    return hashlib.sha1(repr(value).encode()).hexdigest()[:12]


def _child(workload: str, lib: str, trace: bool, digest: bool) -> None:
    out: dict = {}
    kept: list = []

    def step(name, fn):
        start = time.perf_counter()
        result = fn()
        out[name] = round((time.perf_counter() - start) * 1000, 1)
        return result

    import tif1

    if trace:
        _install_trace()
    if workload == "standings":
        kept.append(step("driver_standings", lambda: tif1.get_driver_standings(2024, lib=lib)))
        kept.append(
            step("constructor_standings", lambda: tif1.get_constructor_standings(2024, lib=lib))
        )
    elif workload.startswith("chart"):
        import matplotlib as mpl

        mpl.use("Agg")
        where = (2025, "Bahrain Grand Prix", "Race")
        if workload == "chart_downforce":
            step("chart", lambda: tif1.charts.plot_downforce_levels(*where))
        else:
            drivers = ["VER", "NOR"] if workload == "chart" else None
            step("chart", lambda: tif1.charts.plot_speed_traces(*where, drivers=drivers))
    else:
        kind = "Qualifying" if workload.endswith("_quali") else "Race"
        session = step(
            "get_session", lambda: tif1.get_session(2025, "Bahrain Grand Prix", kind, lib=lib)
        )
        step("load", lambda: session.load(telemetry=workload != "circuit"))
        laps = session.laps

        def fastest(driver):
            lap = laps.pick_drivers(driver).pick_fastest()
            return None if lap is None else lap.get_car_data().add_distance()

        if workload.startswith("fastest_loop"):
            kept += step("loop", lambda: [fastest(d) for d in session.drivers])
        elif workload == "car_data_all":
            kept += step("loop", lambda: [session.car_data[d] for d in session.drivers])
        elif workload == "merged4":
            kept += step("loop", lambda: [laps.pick_drivers(d).telemetry for d in NAMED])
        elif workload in ("fastest1", "fastest2", "fastest4"):
            kept += step("loop", lambda: [fastest(d) for d in NAMED[: int(workload[-1])]])
        elif workload in ("top2", "top3"):
            n = int(workload[-1])
            kept += step("loop", lambda: [fastest(d) for d in list(session.drivers)[:n]])
        elif workload == "lap1_loop":
            kept += step(
                "loop",
                lambda: [lap.get_car_data() for _, lap in laps.pick_laps(1).iterlaps()],
            )
        elif workload == "laps_loop":
            kept += step(
                "loop", lambda: [x.telemetry for _, x in laps.pick_drivers("VER").iterlaps()]
            )
        elif workload == "circuit":
            info = step("circuit_info", session.get_circuit_info)
            kept.append(info.corners)
        else:
            raise SystemExit(f"unknown workload {workload!r}")
    out["in_process"] = round(_now(), 1)
    mods = ("pandas", "polars", "numpy", "pyarrow", "niquests")
    out["mods"] = " ".join(m for m in mods if m in sys.modules)
    if digest:
        out["digest"] = _digest([_digest(v) for v in kept])
    if trace:
        out["log"] = sorted(LOG)
    print("@@" + json.dumps(out), flush=True)


def _run(src: str, lib: str, workload: str, tmp: str, flags: list[str], env_extra: dict) -> dict:
    Path(tmp).mkdir(parents=True, exist_ok=True)
    cache_dir = tempfile.mkdtemp(prefix="cold-", dir=tmp)
    env = dict(os.environ, TIF1_CACHE_DIR=cache_dir, PYTHONPATH=str(Path(src).resolve()))
    env.pop("TIF1_OFFLINE_MODE", None)
    env.update(env_extra)
    cmd = [sys.executable, str(Path(__file__).resolve()), "--child", "--lib", lib, *flags, workload]
    start = time.perf_counter()
    try:
        proc = subprocess.run(
            cmd, capture_output=True, text=True, env=env, check=False, timeout=120
        )
        wall = (time.perf_counter() - start) * 1000
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)
    line = next((x[2:] for x in proc.stdout.splitlines() if x.startswith("@@")), None)
    if line is None:
        raise RuntimeError(f"{workload} failed: {proc.stderr[-2000:]}")
    record = json.loads(line)
    record["wall"] = round(wall, 1)
    record["warnings"] = proc.stderr.count("WARNING")
    return record


def _print_trace(record: dict) -> None:
    log = record.pop("log")
    for start, end, client, thread, url in log:
        print(f"{start:8.0f} {end - start:6.0f} ms {client:8} {thread[:22]:22} {url[-72:]}")
    # Per file, whatever the CDN host: a fallback of the same file counts as a repeat.
    urls = ["/".join(entry[4].rsplit(" ", 1)[0].split("/")[-3:]) for entry in log]
    repeated = sorted({url for url in urls if urls.count(url) > 1})
    print(f"requests {len(urls)}, fetched more than once {len(repeated)}")
    for url in repeated:
        print(f"  {urls.count(url)}x {url}")
    edges = sorted([(e[0], 1) for e in log] + [(e[1], -1) for e in log])
    in_flight, last, spent = 0, 0.0, {"none": 0.0, "one": 0.0, "several": 0.0}
    for at, change in edges:
        spent["none" if not in_flight else "one" if in_flight == 1 else "several"] += at - last
        in_flight, last = in_flight + change, at
    print("ms with requests in flight:", {k: round(v) for k, v in spent.items()})


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("workloads", nargs="+")
    parser.add_argument("--lib", default="pandas", choices=["pandas", "polars"])
    parser.add_argument("--src", default="src")
    parser.add_argument("--control-src")
    parser.add_argument("--pairs", type=int, default=5)
    parser.add_argument("--tmp", default=str(Path.home() / "nm10-cold"))
    parser.add_argument("--env", action="append", default=[], help="K=V for the --src arm")
    parser.add_argument("--trace", action="store_true")
    parser.add_argument("--digest", action="store_true")
    parser.add_argument("--out")
    parser.add_argument("--child", action="store_true")
    args = parser.parse_args()
    if args.child:
        _child(args.workloads[0], args.lib, args.trace, args.digest)
        return
    extra = dict(pair.split("=", 1) for pair in args.env)
    flags = ["--trace"] * args.trace + ["--digest"] * args.digest
    results: dict = {}
    for workload in args.workloads:
        if not args.control_src:
            record = _run(args.src, args.lib, workload, args.tmp, flags, extra)
            if args.trace:
                _print_trace(record)
            print(f"[{args.lib}] {workload}: {record}", flush=True)
            continue
        runs: dict[str, list[dict]] = {"control": [], "candidate": []}
        for i in range(args.pairs):
            for arm in ("control", "candidate") if i % 2 == 0 else ("candidate", "control"):
                src = args.control_src if arm == "control" else args.src
                env = {} if arm == "control" else extra
                runs[arm].append(_run(src, args.lib, workload, args.tmp, flags, env))
        results[workload] = runs
        for key in runs["control"][0]:
            pairs = list(
                zip(
                    [r.get(key) for r in runs["control"]],
                    [r.get(key) for r in runs["candidate"]],
                    strict=True,
                )
            )
            if key in ("digest", "mods"):
                values = {value for pair in pairs for value in pair}
                same = "same" if len(values) == 1 else "DIFFERS"
                print(f"[{args.lib}] {workload:14} {key} {same} {sorted(values)}")
                continue
            control = statistics.median(a for a, _ in pairs)
            candidate = statistics.median(b for _, b in pairs)
            won = sum(b < a for a, b in pairs)
            print(
                f"[{args.lib}] {workload:14} {key:14} {control:8.0f} -> {candidate:8.0f}"
                f"  won {won}/{len(pairs)}  {[(round(a), round(b)) for a, b in pairs]}",
                flush=True,
            )
    if args.out and results:
        Path(args.out).write_text(json.dumps(results, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()

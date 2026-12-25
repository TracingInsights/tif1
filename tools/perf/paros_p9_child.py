"""Paros P9: the child processes of `paros_p9_cold_scripts.py` (a script run, the floor, the facts).

Not run by hand: `paros_p9_cold_scripts.py` starts it. It is a file of its own so that a run imports
nothing that tif1 would not import itself: its top level imports only `json`, `os`, `sys` and `time`
(the harness imports asyncio and ssl for its server, which hid their cost from the A/B). The local
certificate is put in place by a hook that patches `wassima.generate_ca_bundle` when tif1 imports
`wassima`, so the import happens where it happens in production.

    python tools/perf/paros_p9_child.py run <workload> <lib> <base> [verify]
    python tools/perf/paros_p9_child.py floor <workload> <lib> <base> <plan.json>
    python tools/perf/paros_p9_child.py facts

Pitfall: `P9_PROBE` (import, profile) installs its import hook before tif1 is imported; a module that is
already in `sys.modules` is not reported.
"""

import json
import os
import sys
import time

YEAR, GP, SESSION = 2025, "Bahrain Grand Prix", "Race"
FOUR = ("VER", "LEC", "NOR", "PIA")
MODULES = ("pandas", "numpy", "polars", "pyarrow", "niquests", "matplotlib", "asyncio", "ssl")


def _trust_local(pem_path: str) -> None:
    """Trust the local CDN only: patch `wassima.generate_ca_bundle` when tif1 imports wassima."""
    with open(pem_path, encoding="utf-8") as handle:
        pem = handle.read()

    def patch(module) -> None:
        module.generate_ca_bundle = lambda *_args, **_kwargs: pem

    if "wassima" in sys.modules:
        patch(sys.modules["wassima"])
        return

    class _Hook:
        @staticmethod
        def find_spec(name, *_args):
            if name != "wassima":
                return None
            sys.meta_path.remove(_Hook)
            import importlib.util

            spec = importlib.util.find_spec(name)
            loader = spec.loader
            run = loader.exec_module

            def exec_module(module):
                run(module)
                patch(module)

            loader.exec_module = exec_module
            return spec

    sys.meta_path.insert(0, _Hook)


def _workload(workload: str, lib: str, step, out: dict) -> list:
    import tif1

    frames: list = []
    if workload == "chart":
        import matplotlib as mpl

        mpl.use("Agg")
        from pathlib import Path

        target = Path(os.environ["TIF1_CACHE_DIR"]) / "p9_chart.png"
        step(
            "chart",
            lambda: tif1.charts.plot_speed_traces(
                YEAR, GP, SESSION, save_path=str(target), lib=lib
            ),
        )
        png = target.read_bytes()
        out["png_bytes"] = len(png)
        import hashlib

        out["png_sha"] = hashlib.sha256(png).hexdigest()
        return frames
    session = step("get_session", lambda: tif1.get_session(YEAR, GP, SESSION, lib=lib))
    if workload == "results":
        frames.append(step("laps", lambda: session.laps))
        frames.append(step("results", lambda: session.results))
        return frames
    step("load", session.load)
    laps = session.laps
    if workload == "fastest":
        frames.append(step("tel", lambda: laps.pick_fastest().get_telemetry()))
    elif workload == "fastest_each":
        frames.extend(
            step(
                "tel",
                lambda: [
                    laps.pick_drivers(d).pick_fastest().get_car_data() for d in session.drivers
                ],
            )
        )
    elif workload == "four":
        frames.extend(step("tel", lambda: [laps.pick_drivers(d).telemetry for d in FOUR]))
    return frames


def _child(workload: str, lib: str, base: str, verify: bool) -> None:
    import atexit

    # Registered first, so it runs last: the epoch at which the exit hooks are done.
    atexit.register(lambda: print(f"C10_EXIT {time.time()}", file=sys.stderr, flush=True))
    out: dict[str, object] = {"t_child": time.time()}
    t_proc = time.perf_counter()
    offline = base in ("", "-")
    if not offline:
        _trust_local(os.environ["C10_CA_PEM"])

    def step(name, fn):
        t0 = time.perf_counter()
        r = fn()
        out[name] = round(out.get(name, 0.0) + (time.perf_counter() - t0) * 1000, 2)
        return r

    probe = os.environ.get("P9_PROBE", "")
    if probe:
        _install_probe(probe, out)
    import tif1  # noqa: F401  (its import is part of the measured start)

    if not offline:
        from tif1.cdn import CDNSource, get_cdn_manager

        manager = get_cdn_manager()
        manager.sources = [CDNSource(name="local", base_url=base, priority=1)]
        manager._failure_counts = {"local": 0}
    out["import"] = round((time.perf_counter() - t_proc) * 1000, 2)
    c0 = time.process_time()
    profiler = None
    if "profile" in probe:
        import cProfile

        profiler = cProfile.Profile()
        profiler.enable()
    frames = _workload(workload, lib, step, out)
    if profiler is not None:
        import io
        import pstats

        profiler.disable()
        for order, rows in (("tottime", 25), ("cumulative", 40)):
            text = io.StringIO()
            pstats.Stats(profiler, stream=text).sort_stats(order).print_stats(rows)
            print(text.getvalue(), file=sys.stderr)
    out["in_process_total"] = round((time.perf_counter() - t_proc) * 1000, 2)
    out["cpu"] = round((time.process_time() - c0) * 1000, 1)
    import threading

    out["threads"] = threading.active_count()
    out["modules"] = [name for name in MODULES if name in sys.modules]
    if not offline:
        from tif1.core_utils import json_utils

        out["columnar_native"] = bool(json_utils.native_columnar_decoder_available())
    try:
        import resource

        out["peak_rss_mb"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)
    except ImportError:
        pass
    if verify:
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from corinth_c10_cold_local import _frame_digest

        out["digest"] = _frame_digest(frames) if frames else out.get("png_sha")
        out["frames"] = len(frames)
    print(json.dumps(out))


def _install_probe(probe: str, out: dict) -> None:
    """`P9_PROBE`: who imports asyncio/niquests first (stack on stderr), which laps path ran."""
    import importlib.abc
    import threading
    import traceback

    watched = {"asyncio", "niquests"}

    class _Finder(importlib.abc.MetaPathFinder):
        def find_spec(self, name, *_args):
            if name in watched:
                watched.discard(name)
                stack = "".join(traceback.format_stack(limit=14)[:-1])
                where = threading.current_thread().name
                print(f"P9_IMPORT {name} on {where}:\n{stack}", file=sys.stderr)

    sys.meta_path.insert(0, _Finder())
    from tif1 import core

    original = (
        core.Session._laps_from_session_bundle
        if hasattr(core.Session, "_laps_from_session_bundle")
        else None
    )
    if original is not None:

        def traced(self):
            t0 = time.perf_counter()
            result = original(self)
            out["bundle_laps"] = [result is not None, round((time.perf_counter() - t0) * 1000, 2)]
            return result

        core.Session._laps_from_session_bundle = traced


def _facts() -> None:
    """Offline, on the primed cache: the laps that the workloads read (for the floor's plans)."""
    import tif1
    from tif1.charts import _common
    from tif1.core import _personal_best_laps

    session = tif1.get_session(YEAR, GP, SESSION, lib="pandas")
    laps = session.laps
    fastest = laps.pick_fastest()
    best = _personal_best_laps(laps, "pandas")
    counts = laps.groupby("Driver", observed=True)["LapNumber"].max()
    print(
        json.dumps(
            {
                "fastest": [str(fastest["Driver"]), int(fastest["LapNumber"])],
                "best": best,
                "top2": list(_common.resolve_drivers(session, None, 2)),
                "last_lap": {str(k): int(v) for k, v in counts.items()},
            }
        )
    )


def _floor(workload: str, lib: str, base: str, plan_path: str) -> None:
    """The least a script can do: imports on the main thread, the files on threads."""
    t_proc = time.perf_counter()
    out: dict[str, object] = {"t_child": time.time()}
    with open(plan_path, encoding="utf-8") as handle:
        stages = json.load(handle)[workload]
    with open(os.environ["C10_CA_PEM"], encoding="utf-8") as handle:
        pem = handle.read()
    port = int(base.rsplit(":", 1)[1].split("/", 1)[0])
    net: dict[str, float] = {}
    sizes: list[int] = []

    def network() -> None:
        import http.client
        import ssl
        import threading
        import zlib
        from concurrent.futures import ThreadPoolExecutor
        from urllib.parse import quote

        t0 = time.perf_counter()
        context = ssl.create_default_context(cadata=pem)
        context.set_alpn_protocols(["http/1.1"])
        idle: list = []
        lock = threading.Lock()

        def get(path: str) -> bytes:
            with lock:
                conn = idle.pop() if idle else None
            if conn is None:
                conn = http.client.HTTPSConnection("127.0.0.1", port, context=context, timeout=30)
            conn.request("GET", quote(path), headers={"Accept-Encoding": "gzip"})
            response = conn.getresponse()
            body = response.read()
            if response.status != 200:
                raise SystemExit(f"floor: {response.status} for {path}")
            sizes.append(len(body))
            if (response.getheader("Content-Encoding") or "") == "gzip":
                body = zlib.decompress(body, 16 + zlib.MAX_WBITS)
            with lock:
                idle.append(conn)
            return body

        def decode(path: str) -> None:
            body = get(path)
            if path.endswith("session.v1.bin"):
                from tif1.core_utils.json_codec import codec
                from tif1.core_utils.session_bundle import decode_bundle

                for member in decode_bundle(body).entries.values():
                    codec.loads(member)
            elif path.endswith(".raw"):
                pass  # a file of the paper question: its bytes only
            elif path.endswith(".bin"):
                from tif1.core_utils.columnar_telemetry import decode_driver_file

                decode_driver_file(body)
            else:
                from tif1.core_utils.json_utils import decode_telemetry_payload

                decode_telemetry_payload(body)

        for index, stage in enumerate(stages):
            if len(stage) == 1:
                decode(stage[0])
            else:
                with ThreadPoolExecutor(min(22, len(stage))) as pool:
                    list(pool.map(decode, stage))
            net[f"stage{index + 1}"] = round((time.perf_counter() - t0) * 1000, 1)

    import importlib
    import threading

    failed: list[BaseException] = []

    def guarded() -> None:
        try:
            network()
        except BaseException as error:  # a thread keeps its failure to itself
            failed.append(error)

    thread = threading.Thread(target=guarded)
    thread.start()
    names = ["tif1", "polars"] if lib == "polars" else ["tif1", "pandas", "tif1.models"]
    names.append("tif1.core")
    if workload == "chart":
        names.append("matplotlib.pyplot")
    for name in names:
        importlib.import_module(name)
    out["imports"] = round((time.perf_counter() - t_proc) * 1000, 1)
    thread.join()
    if failed:
        raise RuntimeError("the network half of the floor failed") from failed[0]
    out.update(net)
    out["in_process_total"] = round((time.perf_counter() - t_proc) * 1000, 2)
    out["requests"] = len(sizes)
    out["wire_bytes"] = sum(sizes)
    out["round_trips"] = len(stages)
    print(json.dumps(out))


def main() -> None:
    mode, args = sys.argv[1], sys.argv[2:]
    if mode == "run":
        workload, lib, base = args[:3]
        _child(workload, lib, base, verify=len(args) > 3)
    elif mode == "floor":
        _floor(*args[:4])
    else:
        _facts()


if __name__ == "__main__":
    main()

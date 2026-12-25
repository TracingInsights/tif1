"""Where the time of a cold race goes when it is read from the `tel.v3` files.

    python tools/perf/paros_split.py --cache <primed cache> --src src [--lib pandas] [--link-mbps 100 --conn-mbps 50]

Serves the session with the local CDN of `corinth_c8_cold_local.py` in a process of its own and prints:

- `floor`: a script without tif1's pipeline that downloads every columnar file on 16 connections and
  decodes them (zstd and `tel_decode_file`) in the same threads;
- `run`: `get_session`, `laps`, `fetch_all_laps_telemetry()` with the wall and CPU time of each step
  (CPU above the wall: threads work in parallel);
- `profile`: the same run under cProfile (main thread only), by own and by cumulative time.

Needs a tif1-native with the `tel_*` kernels (0.4.0); without them tif1 reads the lap JSON and the
script stops. Pitfall: the profile makes Python calls slower, so read shares from it, not times.
"""

import argparse
import contextlib
import cProfile
import http.client
import io
import json
import os
import pstats
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote

sys.path.insert(0, str(Path(__file__).resolve().parent))
import corinth_c8_cold_local as harness


def floor(port: int, paths: list[str], threads: int = 16) -> None:
    import threading

    from tif1.core_utils.columnar_telemetry import decode_driver_file

    local = threading.local()

    def one(path: str) -> tuple[float, float, int]:
        if not hasattr(local, "conn"):
            local.conn = http.client.HTTPConnection("127.0.0.1", port)
        t0 = time.perf_counter()
        local.conn.request("GET", quote(path))
        body = local.conn.getresponse().read()
        t1 = time.perf_counter()
        laps = decode_driver_file(body)
        return t1 - t0, time.perf_counter() - t1, len(laps)

    t0, c0 = time.perf_counter(), time.process_time()
    with ThreadPoolExecutor(threads) as pool:
        done = list(pool.map(one, paths))
    print(
        f"floor: wall {1000 * (time.perf_counter() - t0):.0f} ms, CPU "
        f"{1000 * (time.process_time() - c0):.0f}, files {len(done)}, laps {sum(d[2] for d in done)}, "
        f"decode summed over threads {1000 * sum(d[1] for d in done):.0f}"
    )


def child(lib: str, base: str, *, profile: bool) -> None:
    import tif1
    from tif1.cdn import CDNSource, get_cdn_manager
    from tif1.core_utils import json_utils

    if not json_utils.native_columnar_decoder_available():
        raise SystemExit("tif1-native has no tel_* kernels: install 0.4.0")
    manager = get_cdn_manager()
    manager.sources = [CDNSource(name="local", base_url=base, priority=1)]
    manager._failure_counts = {"local": 0}
    line = []

    def step(name, call):
        t0, c0 = time.perf_counter(), time.process_time()
        value = call()
        wall, cpu = time.perf_counter() - t0, time.process_time() - c0
        line.append(f"{name} {1000 * wall:.0f} (CPU {1000 * cpu:.0f})")
        return value

    session = step(
        "get_session", lambda: tif1.get_session(harness.YEAR, harness.GP, harness.SESSION, lib=lib)
    )
    step("laps", lambda: session.laps)
    profiler = cProfile.Profile()
    with profiler if profile else contextlib.nullcontext():
        step("all_tel", session.fetch_all_laps_telemetry)
    t0 = time.perf_counter()
    if profile:
        for order, rows in (("tottime", 28), ("cumulative", 45)):
            text = io.StringIO()
            pstats.Stats(profiler, stream=text).sort_stats(order).print_stats(rows)
            print(text.getvalue().replace(str(Path(tif1.__file__).parent), "tif1"))
    print("run:", ", ".join(line), flush=True)
    print(f"  after the last step {1000 * (time.perf_counter() - t0):.0f}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache")
    parser.add_argument("--src", default="src")
    parser.add_argument("--lib", default="pandas", choices=["pandas", "polars"])
    parser.add_argument("--link-mbps", type=float, default=100.0, help="link MB/s")
    parser.add_argument("--conn-mbps", type=float, default=50.0, help="per-connection MB/s")
    parser.add_argument("--rtt-ms", type=float, default=30.0)
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--profile", action="store_true")
    parser.add_argument("--child", choices=["floor", "run", "profile"])
    parser.add_argument("--base")
    parser.add_argument("--paths")
    args = parser.parse_args()
    if args.child == "floor":
        floor(int(args.base), json.loads(Path(args.paths).read_text(encoding="utf-8")))
        return
    if args.child:
        child(args.lib, args.base, profile=args.child == "profile")
        return
    args.log_paths = False
    sys.path.insert(0, str(Path(args.src).resolve()))
    files, gz = harness._load_files(args.cache, False, 19)
    files.update(harness._tree_files(sys.executable, args.src, args.cache, 19))
    server = harness.LocalCDN(files, gz, args)
    server.start()
    race = f"{harness.PREFIX}{harness.YEAR}@main/{harness.GP}/{harness.SESSION}/"
    paths = [p for p in files if p.startswith(race) and "/tel.v3." in p]
    print(f"{len(paths)} files, {sum(len(files[p]) for p in paths) / 1e6:.2f} MB", flush=True)
    with tempfile.TemporaryDirectory() as folder:
        listed = Path(folder) / "paths.json"
        listed.write_text(json.dumps(paths), encoding="utf-8")
        jobs = [("floor", str(server.port))] * args.reps
        base = f"http://127.0.0.1:{server.port}/gh/TracingInsights"
        jobs += [("run", base)] * args.reps + [("profile", base)] * args.profile
        for i, (kind, where) in enumerate(jobs):
            env = dict(
                os.environ,
                TIF1_CACHE_DIR=f"{folder}/{i}",
                TIF1_CDN_FIRST_WAVE="false",
                TIF1_CDN_HEDGE="false",
                TIF1_ERGAST_RESULTS="false",
                TIF1_TELEMETRY_COLUMNAR="true",
                PYTHONPATH=str(Path(args.src).resolve()),
            )
            env.pop("TIF1_OFFLINE_MODE", None)
            command = [
                sys.executable,
                __file__,
                "--child",
                kind,
                "--base",
                where,
                "--lib",
                args.lib,
            ]
            t0 = time.perf_counter()
            subprocess.run([*command, "--paths", str(listed)], env=env, check=True)
            size = sum(p.stat().st_size for p in Path(f"{folder}/{i}").glob("*")) / 1e6
            print(
                f"  process {1000 * (time.perf_counter() - t0):.0f}, cache {size:.0f} MB",
                flush=True,
            )


if __name__ == "__main__":
    main()

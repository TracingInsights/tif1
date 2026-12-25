"""Paros P4: the stdlib client against niquests on the real CDN, for files of the size of `tel.v3`.

    python tools/perf/paros_p4_link_probe.py [--files 48] [--parallel 8] [--reps 3]

The local harness speaks HTTP/1.1 only and its handshake costs no round trip, so it cannot say how
tif1's stdlib client (`first_wave._StdlibClient`: HTTP/1.1, one connection per parallel request)
compares with niquests (HTTP/2 on jsDelivr, the OCSP check) on a real link. The `tel.v3` files are
not published, so this probe downloads public lap files of about the same size (the gzipped
`{lap}_tel.json` of one driver, 2025 Bahrain race, 60 to 90 KB each) from jsDelivr.

Each run is a fresh interpreter: it imports the client, downloads `--files` laps with `--parallel`
threads and prints the wall time from the start of the process, the CPU time, and the bytes.
The arms alternate. Nothing is cached and nothing is uploaded.

Pitfalls: at most 8 requests at a time (the round's limit for the public CDN), so the pool of 22
that tif1 uses is not measured here. jsDelivr answers from its cache after the first request, so the
first repetition can be slower: read the later ones. The sandbox sits in a data centre: its round
trip to the CDN is a few milliseconds, a home link has 15 to 40.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

BASE = "https://cdn.jsdelivr.net/gh/TracingInsights/2025@main/Bahrain%20Grand%20Prix/Race/VER/"


def _child(arm: str, files: int, parallel: int) -> None:
    t0, c0 = time.perf_counter(), time.process_time()
    urls = [f"{BASE}{lap}_tel.json" for lap in range(1, files + 1)]
    parallel = min(parallel, 8)
    if arm == "stdlib":
        from tif1 import first_wave

        client = first_wave._build_client()
        if client is None:
            raise SystemExit("no stdlib client here (a proxy, or no wassima)")

        def get(url: str) -> int:
            status, body = client.get_with_status(url, 30)
            return len(body) if status == 200 and body is not None else -1

    else:
        from tif1.http_session import get_session

        session = get_session()

        def get(url: str) -> int:
            response = session.get(url, timeout=30)
            return len(response.content) if response.status_code == 200 else -1

    ready = time.perf_counter()
    with ThreadPoolExecutor(parallel) as pool:
        sizes = list(pool.map(get, urls))
    print(
        json.dumps(
            {
                "arm": arm,
                "wall_ms": round(1000 * (time.perf_counter() - t0), 1),
                "client_ready_ms": round(1000 * (ready - t0), 1),
                "cpu_ms": round(1000 * (time.process_time() - c0), 1),
                "failed": sum(size < 0 for size in sizes),
                "decoded_mb": round(sum(s for s in sizes if s > 0) / 1e6, 2),
            }
        ),
        flush=True,
    )
    os._exit(0)  # no exit hooks: the probe measures the download


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--child", choices=["stdlib", "niquests"])
    parser.add_argument("--files", type=int, default=48)
    parser.add_argument("--parallel", type=int, default=8)
    parser.add_argument("--reps", type=int, default=3)
    args = parser.parse_args()
    if args.child:
        _child(args.child, args.files, args.parallel)
        return
    for rep in range(args.reps):
        for arm in ("stdlib", "niquests") if rep % 2 == 0 else ("niquests", "stdlib"):
            command = [sys.executable, str(Path(__file__).resolve()), "--child", arm]
            command += ["--files", str(args.files), "--parallel", str(args.parallel)]
            with tempfile.TemporaryDirectory(prefix="tif1-p4-probe-") as cache_dir:
                env = dict(os.environ, TIF1_CACHE_DIR=cache_dir)
                env.pop("TIF1_OFFLINE_MODE", None)
                t0 = time.perf_counter()
                proc = subprocess.run(command, env=env, capture_output=True, text=True, check=False)
                wall = 1000 * (time.perf_counter() - t0)
            out = proc.stdout.strip()
            line = out.splitlines()[-1] if out else proc.stderr[-400:]
            print(f"rep {rep} process {wall:.0f} ms  {line}", flush=True)


if __name__ == "__main__":
    main()

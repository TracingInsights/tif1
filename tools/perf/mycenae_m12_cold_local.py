"""Mycenae M12: cold telemetry A/B against the local throttled HTTPS CDN.

The live link's noise hides a saving of some tens of milliseconds, so this
harness serves the 2025 Bahrain race from a primed cache with the TLS server of
``corinth_c10_cold_local.py`` and adds the lap telemetry files of the drivers
the workloads read. The production cold path runs unchanged (stdlib first
wave, telemetry bridge, SQLite and frame-tier writers, exit hooks). Each run is
a fresh interpreter on an empty cache; the arms alternate.

Workloads: ``fastest_lap_tel``, ``driver_tel`` (VER's laps, the merged
telemetry), ``driver_tel_x2`` (then LEC's: the second wave), ``driver_numpy``
(``driver_tel``, then a numpy read of the result: what a script that needs
numpy anyway pays).

``--verify`` runs every workload once per arm, compares the frames, reopens
the cache the run wrote in a second process (``TIF1_OFFLINE_MODE``) and
compares what the tiers give back.

Usage (from the repo root, through tools/perf/heavy.py):
    python tools/perf/mycenae_m12_cold_local.py --cache $R/cache/warm \
        --control-src $R/control/src --candidate-src src --lib polars --reps 8 \
        --workloads driver_tel,driver_tel_x2 --out out.json
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import shutil
import sqlite3
import ssl
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import unquote

sys.path.insert(0, str(Path(__file__).resolve().parent))
from corinth_c10_cold_local import (
    PREFIX,
    LocalCDN,
    _cache_files,
    _frame_digest,
    _tls_files,
)

YEAR, GP = 2025, "Bahrain Grand Prix"
DRIVERS = ("VER", "LEC")
WORKLOADS = ("fastest_lap_tel", "driver_tel", "driver_tel_x2", "driver_numpy")


def _child(workload: str, lib: str, base: str, verify: bool) -> None:
    import atexit

    def at_exit() -> None:
        flags = {name: name in sys.modules for name in ("numpy", "pyarrow", "niquests")}
        print("M12_EXIT " + json.dumps({"t": time.time(), **flags}), file=sys.stderr, flush=True)

    atexit.register(at_exit)  # registered first, so it runs after tif1's hooks
    if base:
        import wassima

        pem = Path(os.environ["M12_CA_PEM"]).read_text(encoding="utf-8")
        wassima.generate_ca_bundle = lambda *_args, **_kwargs: pem
    out: dict[str, object] = {"t_child": time.time()}
    start = time.perf_counter()

    def step(name, fn):
        t0 = time.perf_counter()
        result = fn()
        out[name] = round((time.perf_counter() - t0) * 1000, 2)
        return result

    import tif1

    if base:
        from tif1.cdn import CDNSource, get_cdn_manager

        manager = get_cdn_manager()
        manager.sources = [CDNSource(name="local", base_url=base, priority=1)]
        manager._failure_counts = {"local": 0}
    session = step("get_session", lambda: tif1.get_session(YEAR, GP, "Race", lib=lib))
    laps = step("laps", lambda: session.laps)
    frames = []
    if workload == "fastest_lap_tel":
        frames.append(step("tel", lambda: session.get_fastest_lap_tel()))
    else:
        frames.append(step("tel", lambda: laps.pick_driver("VER").telemetry))
        if workload == "driver_tel_x2":
            frames.append(step("tel2", lambda: laps.pick_driver("LEC").telemetry))
        if workload == "driver_numpy":
            step("numpy", lambda: float(frames[0]["Speed"].to_numpy().mean()))
    out["in_process"] = round((time.perf_counter() - start) * 1000, 2)
    out["t_end"] = time.time()
    if verify:
        out["digest"] = _frame_digest(frames)
    print(json.dumps(out))


def _telemetry_files(cache_dir: str) -> dict[str, bytes]:
    """jsDelivr path -> body of the lap files of ``DRIVERS`` in a primed cache."""
    from tif1.cache import _decode_sqlite_value

    conn = sqlite3.connect(f"file:{Path(cache_dir).as_posix()}/cache.sqlite?mode=ro", uri=True)
    files = {}
    for gp, session, driver, lap, data in conn.execute(
        "SELECT gp, session, driver, lap, data FROM telemetry_cache WHERE year = ? "
        f"AND session = 'Race' AND driver IN ({', '.join('?' for _ in DRIVERS)})",
        (YEAR, *DRIVERS),
    ):
        if unquote(gp) != GP:
            continue
        raw = _decode_sqlite_value(data)
        raw = raw if isinstance(raw, bytes) else raw.encode()
        files[f"{PREFIX}{YEAR}@main/{GP}/{session}/{driver}/{lap}_tel.json"] = (
            b'{"tel":' + raw + b"}"
        )
    conn.close()
    return files


def _run(workload, lib, src, base, pem, cache_dir, verify, offline=False) -> dict:
    env = dict(
        os.environ,
        TIF1_CACHE_DIR=cache_dir,
        TIF1_CDN_HEDGE="false",
        M12_CA_PEM=str(pem),
        PYTHONPATH=str(Path(src).resolve()),
    )
    env.pop("TIF1_OFFLINE_MODE", None)
    if offline:
        env["TIF1_OFFLINE_MODE"] = "true"
    command = [sys.executable, str(Path(__file__).resolve()), "--child", workload, "--lib", lib]
    command += [*(["--base", base] if not offline else []), *(["--verify"] if verify else [])]
    t0 = time.perf_counter()
    done = subprocess.run(command, capture_output=True, text=True, env=env, check=False)
    wall = (time.perf_counter() - t0) * 1000
    if done.returncode:
        raise RuntimeError(done.stderr[-3000:])
    record = json.loads(done.stdout.strip().splitlines()[-1])
    exits = [line for line in done.stderr.splitlines() if line.startswith("M12_EXIT ")]
    last = json.loads(exits[-1].removeprefix("M12_EXIT "))
    record["exit_hooks"] = round((last.pop("t") - record.pop("t_end")) * 1000, 2)
    record.pop("t_child")
    return {"wall": round(wall, 2), **record, **last}


def main() -> None:
    """Serve the session, interleave the arms, print and store the medians."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--child", default="")
    parser.add_argument("--base", default="")
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--lib", default="polars", choices=["pandas", "polars"])
    parser.add_argument("--reps", type=int, default=8)
    parser.add_argument("--cache")
    parser.add_argument("--control-src")
    parser.add_argument("--candidate-src")
    parser.add_argument("--workloads", default=",".join(WORKLOADS))
    parser.add_argument("--link-mbps", type=float, default=10.0, help="link MB/s")
    parser.add_argument("--conn-mbps", type=float, default=6.0, help="per-connection MB/s")
    parser.add_argument("--rtt-ms", type=float, default=30.0, help="first-byte delay")
    parser.add_argument("--out", default="")
    args = parser.parse_args()
    if args.child:
        _child(args.child, args.lib, args.base, args.verify)
        return
    args.log_paths = False
    bodies = {**_cache_files(args.cache), **_telemetry_files(args.cache)}
    files = {path: gzip.compress(body, 6) for path, body in bodies.items()}
    workdir = Path(tempfile.mkdtemp(prefix="tif1-m12-"))
    summary: dict[str, dict] = {}
    try:
        cert, key = _tls_files(workdir)
        tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        tls.load_cert_chain(cert, key)
        tls.set_alpn_protocols(["http/1.1"])
        server = LocalCDN(files, set(files), args, tls)
        server.start()
        base = f"https://127.0.0.1:{server.port}/gh/TracingInsights"
        sources = {"control": args.control_src, "candidate": args.candidate_src}
        for workload in args.workloads.split(","):
            runs: dict[str, list[dict]] = {"control": [], "candidate": []}
            for rep in range(1 if args.verify else args.reps):
                for arm in list(sources) if rep % 2 == 0 else list(sources)[::-1]:
                    cache_dir = str(workdir / f"{workload}-{arm}-{rep}")
                    Path(cache_dir).mkdir()
                    record = _run(
                        workload, args.lib, sources[arm], base, cert, cache_dir, args.verify
                    )
                    if args.verify:
                        # Both trees read the rows this arm wrote.
                        for reader, src in sources.items():
                            again = _run(
                                workload, args.lib, src, base, cert, cache_dir, True, offline=True
                            )
                            record[f"warm_{reader}"] = again["digest"]
                    runs[arm].append(record)
                    shutil.rmtree(cache_dir, ignore_errors=True)
            keys = [k for k, v in runs["control"][0].items() if type(v) in (int, float)]
            medians = {
                arm: {k: round(statistics.median(r[k] for r in rows), 1) for k in keys}
                for arm, rows in runs.items()
            }
            pairs = list(zip(runs["control"], runs["candidate"], strict=True))
            wins = {k: sum(b[k] < a[k] for a, b in pairs) for k in keys}
            imports = {
                arm: {k: sum(r[k] for r in rows) for k in ("numpy", "pyarrow", "niquests")}
                for arm, rows in runs.items()
                if isinstance(rows[0]["numpy"], bool)
            }
            summary[workload] = {"medians": medians, "wins": wins, "imports": imports, "runs": runs}
            print(f"[{args.lib}] {workload} ({len(pairs)} pairs) imports at exit {imports}")
            for k in keys:
                a, b = medians["control"][k], medians["candidate"][k]
                print(f"    {k:12} {a:8.1f} -> {b:8.1f}  won {wins[k]}/{len(pairs)}")
            if args.verify:
                digests = {
                    r[k] for rows in runs.values() for r in rows for k in r if k.startswith("warm_")
                } | {r["digest"] for rows in runs.values() for r in rows}
                print(f"    digests equal (cold, warm by both trees): {len(digests) == 1}")
            sys.stdout.flush()
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    if args.out:
        text = json.dumps({"args": vars(args), "summary": summary}, indent=1) + "\n"
        Path(args.out).write_text(text, encoding="utf-8")


if __name__ == "__main__":
    main()

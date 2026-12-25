"""Paros P4: cold A/B of the `tel.v3` download path against a local, throttled CDN over TLS.

    python tools/perf/paros_p4_cold_local.py --cache <primed cache> --files-pkl out/p4_files.pkl \\
        --control-src <control>/src --candidate-src src --lib pandas --reps 8 \\
        --link-mbps 100 --conn-mbps 50 --workloads all_tel --out p4.json

`corinth_c8_cold_local.py` serves plain HTTP and turns the first wave off, so every request goes
through niquests there. The standard-library client of `first_wave.py` only speaks HTTPS, and a
default cold process starts it in `get_session`. This harness serves the same files over TLS (a
throwaway certificate, as `corinth_c10_cold_local.py` does) and leaves the first wave on, so the
default cold path runs: the stdlib first wave, then the telemetry wave.

Each run is a fresh interpreter on an empty cache. Control and candidate alternate. Each child
reports, in milliseconds from its start:

- the steps of the workload (`get_session`, `laps`, `all_tel`, ...);
- `dl_start`/`dl_end`: the first start and the last end of `async_fetch._load_driver_file`
  (download and decode of one file), `dl_files` their number, `dl_busy` the summed time in them;
- `gather`: the time inside `fetch_multiple_async`; `tail`: from `dl_end` to the end of the last
  gather (the lap requests that are still open when the last file is there);
- `niquests`: whether niquests was imported; `threads`: threads alive at the end; `maxrss_mb`.

Options:

- `--plain`: plain HTTP and `TIF1_CDN_FIRST_WAVE=false` (the setting of the C8 harness).
- `--primed`: an untimed child reads `laps` first, so the session files are cached and the timed
  child starts no first wave (telemetry of a session that was opened before).
- `--connect-ms`: extra delay before the first answer of every connection (the TCP and TLS round
  trips of a real link; the local handshake itself costs CPU only).
- `--control-env`/`--candidate-env`: `NAME=value,NAME=value` for one arm. `P4_FILE_POOL=n` sets the
  threads of the candidate's file pool (`async_fetch._FILE_POOL_WORKERS`).
- `--no-files`: serve no columnar file (today's CDN: the probe answers 404, the lap JSON follows).
- `--verify`: one run per arm; compares a digest of the frames, then of a second, offline run on
  the cache each arm wrote, and a digest of the telemetry rows of that cache.
- `--files-pkl`: keeps the served files (gzip of the race's JSON, the encoded columnar files) in
  a pickle, because building them takes about a minute. Delete it when the encoder changes.

Pitfalls: the server and the client share the cores. The server speaks HTTP/1.1 only, so niquests
opens one connection per parallel request here; on jsDelivr it multiplexes HTTP/2. Needs a
tif1-native with the `tel_*` kernels (0.4.0).
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import pickle
import shutil
import sqlite3
import ssl
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import corinth_c8_cold_local as c8
from corinth_c10_cold_local import _tls_files

WORKLOADS = ("driver_tel", "notebook4", "all_tel")


# -- child -----------------------------------------------------------------------


def _child(workload: str, lib: str, base: str, verify: bool) -> None:
    t_proc = time.perf_counter()
    pem = os.environ.get("P4_CA_PEM")
    if pem:
        import wassima

        text = Path(pem).read_text(encoding="utf-8")
        wassima.generate_ca_bundle = lambda *_a, **_k: text  # trust the local CDN only
    out: dict[str, object] = {}

    def ms(t: float) -> float:
        return round((t - t_proc) * 1000, 2)

    def step(name, fn):
        t0 = time.perf_counter()
        value = fn()
        out[name] = round((time.perf_counter() - t0) * 1000, 2)
        return value

    import tif1
    from tif1 import async_fetch
    from tif1.cdn import CDNSource, get_cdn_manager
    from tif1.core_utils import json_utils

    if not json_utils.native_columnar_decoder_available():
        raise SystemExit("tif1-native has no tel_* kernels: install 0.4.0")
    manager = get_cdn_manager()
    manager.sources = [CDNSource(name="local", base_url=base, priority=1)]
    manager._failure_counts = {"local": 0}

    spans: list[tuple[float, float]] = []
    gathers: list[tuple[float, float]] = []
    load_file = async_fetch._load_driver_file
    fetch_multiple = async_fetch.fetch_multiple_async

    def traced_file(*args, **kwargs):
        t0 = time.perf_counter()
        try:
            return load_file(*args, **kwargs)
        finally:
            spans.append((t0, time.perf_counter()))

    async def traced_gather(*args, **kwargs):
        t0 = time.perf_counter()
        try:
            return await fetch_multiple(*args, **kwargs)
        finally:
            gathers.append((t0, time.perf_counter()))

    if os.environ.get("P4_FILE_POOL") and hasattr(async_fetch, "_FILE_POOL_WORKERS"):
        async_fetch._FILE_POOL_WORKERS = int(os.environ["P4_FILE_POOL"])
    async_fetch._load_driver_file = traced_file
    async_fetch.fetch_multiple_async = traced_gather

    out["import"] = ms(time.perf_counter())
    session = step("get_session", lambda: tif1.get_session(c8.YEAR, c8.GP, c8.SESSION, lib=lib))
    frames: list = []
    if workload == "laps":
        frames.append(step("laps", lambda: session.laps))
    elif workload == "driver_tel":
        step("laps", lambda: session.laps)
        frames.append(step("driver_tel", lambda: session.laps.pick_driver("VER").telemetry))
    elif workload == "notebook4":
        step("load", lambda: session.load(telemetry="lazy", weather=True, messages=True))
        laps = session.laps
        frames.extend(
            step(
                "driver_tel_x4",
                lambda: [laps.pick_driver(d).telemetry for d in c8.NOTEBOOK_DRIVERS],
            )
        )
    elif workload == "all_tel":
        step("laps", lambda: session.laps)
        result = step("all_tel", session.fetch_all_laps_telemetry)
        out["frames"] = len(result)
        if verify:
            frames.extend(result[k] for k in sorted(result))
    out["in_process_total"] = ms(time.perf_counter())
    if spans:
        out["dl_files"] = len(spans)
        out["dl_start"] = ms(min(s[0] for s in spans))
        out["dl_end"] = ms(max(s[1] for s in spans))
        out["dl_busy"] = round(1000 * sum(b - a for a, b in spans), 1)
    if gathers:
        out["gather"] = round(1000 * sum(b - a for a, b in gathers), 2)
        if spans:
            out["tail"] = round(1000 * (max(g[1] for g in gathers) - max(s[1] for s in spans)), 2)
    out["niquests"] = "niquests" in sys.modules
    out["threads"] = threading.active_count()
    import resource

    out["maxrss_mb"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)
    if verify:
        out["digest"] = c8._frame_digest(frames)
    print(json.dumps(out))


# -- server ----------------------------------------------------------------------


class TlsCDN(c8.LocalCDN):
    """The C8 server over TLS (or plain), with a delay per new connection and a count of them."""

    def __init__(self, files, gz, args, tls: ssl.SSLContext | None) -> None:
        super().__init__(files, gz, args)
        self.tls = tls

    def start(self) -> None:
        ready = threading.Event()

        def run() -> None:
            asyncio.set_event_loop(self.loop)
            server = self.loop.run_until_complete(
                asyncio.start_server(self._handle, "127.0.0.1", 0, backlog=512, ssl=self.tls)
            )
            self.port = server.sockets[0].getsockname()[1]
            ready.set()
            self.loop.run_forever()

        threading.Thread(target=run, daemon=True).start()
        ready.wait()

    async def _handle(self, reader, writer) -> None:
        self.requests["connections"] += 1
        if self.args.connect_ms:
            await asyncio.sleep(self.args.connect_ms / 1000)
        try:
            await super()._handle(reader, writer)
        except ssl.SSLError:
            return


def _served_files(args) -> tuple[dict[str, bytes], set[str]]:
    """The race's files: from the pickle when it is there, else built (and stored)."""
    store = Path(args.files_pkl) if args.files_pkl else None
    if store is not None and store.exists():
        files, gz = pickle.loads(store.read_bytes())
        return files, gz
    files, gz = c8._load_files(args.cache, False, args.level)
    files.update(c8._tree_files(sys.executable, args.candidate_src, args.cache, args.level))
    race = f"{c8.PREFIX}{c8.YEAR}@main/{c8.GP}/{c8.SESSION}/"
    files = {path: body for path, body in files.items() if path.startswith(race)}
    gz &= set(files)
    if store is not None:
        store.parent.mkdir(parents=True, exist_ok=True)
        store.write_bytes(pickle.dumps((files, gz)))
    return files, gz


# -- parent ----------------------------------------------------------------------


def _cache_digest(cache_dir: str) -> str:
    """Count and hash of the telemetry payload rows a run wrote."""
    conn = sqlite3.connect(f"file:{Path(cache_dir).as_posix()}/cache.sqlite?mode=ro", uri=True)
    digest = hashlib.sha256()
    rows = 0
    try:
        for driver, lap, data in conn.execute(
            "SELECT driver, lap, data FROM telemetry_cache ORDER BY driver, lap"
        ):
            rows += 1
            digest.update(f"{driver}/{lap}".encode())
            digest.update(data if isinstance(data, bytes) else str(data).encode())
    finally:
        conn.close()
    return f"{rows}:{digest.hexdigest()[:16]}"


def _child_once(workload, src, base, args, cache_dir, extra_env, *, verify, offline=False) -> dict:
    env = dict(
        os.environ,
        TIF1_CACHE_DIR=cache_dir,
        TIF1_CDN_HEDGE="false",
        TIF1_ERGAST_RESULTS="false",
        TIF1_TELEMETRY_COLUMNAR="true",
        PYTHONPATH=str(Path(src).resolve()),
    )
    env.pop("TIF1_OFFLINE_MODE", None)
    if args.plain:
        env["TIF1_CDN_FIRST_WAVE"] = "false"
    else:
        env["P4_CA_PEM"] = args.ca_pem
    env.update(extra_env)
    if offline:
        env["TIF1_OFFLINE_MODE"] = "true"
    cmd = [sys.executable, str(Path(__file__).resolve()), "--child", workload]
    cmd += ["--lib", args.lib, "--base", base] + (["--verify"] if verify else [])
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, capture_output=True, text=True, env=env, check=False)
    wall = (time.perf_counter() - t0) * 1000
    if proc.returncode != 0:
        raise RuntimeError(f"{workload} failed: {proc.stderr[-3000:]}")
    rec = json.loads(proc.stdout.strip().splitlines()[-1])
    rec["process_wall"] = round(wall, 2)
    return rec


def _run(workload, src, base, args, extra_env, server) -> dict:
    cache_dir = tempfile.mkdtemp(prefix="tif1-p4-cold-")
    try:
        if args.primed:
            _child_once("laps", src, base, args, cache_dir, extra_env, verify=False)
        server.requests.clear()
        rec = _child_once(workload, src, base, args, cache_dir, extra_env, verify=args.verify)
        rec["traffic"] = dict(server.requests)
        if args.verify:
            rec["cache_rows"] = _cache_digest(cache_dir)
            again = _child_once(
                workload, src, base, args, cache_dir, extra_env, verify=True, offline=True
            )
            rec["digest_second"] = again["digest"]
            rec["second_wall"] = again["process_wall"]
        return rec
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


def _summarize(recs: list[dict]) -> dict:
    out = {}
    for key in recs[0]:
        values = [r[key] for r in recs if key in r]
        if all(isinstance(v, bool) for v in values):
            out[key] = sorted(set(values))
        elif all(isinstance(v, int | float) for v in values):
            out[key] = {"median": round(statistics.median(values), 1), "min": round(min(values), 1)}
    return out


def _env_of(text: str) -> dict[str, str]:
    return dict(item.split("=", 1) for item in text.split(",") if item)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--child", default=None)
    parser.add_argument("--base", default="")
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--lib", default="pandas", choices=["pandas", "polars"])
    parser.add_argument("--reps", type=int, default=8)
    parser.add_argument("--cache")
    parser.add_argument("--files-pkl", default=None)
    parser.add_argument("--control-src")
    parser.add_argument("--candidate-src", default="src")
    parser.add_argument("--control-env", default="")
    parser.add_argument("--candidate-env", default="")
    parser.add_argument("--workloads", default="all_tel")
    parser.add_argument("--plain", action="store_true", help="plain HTTP, no first wave")
    parser.add_argument("--primed", action="store_true", help="session files cached before")
    parser.add_argument("--no-files", action="store_true", help="serve no columnar file")
    parser.add_argument("--link-mbps", type=float, default=100.0)
    parser.add_argument("--conn-mbps", type=float, default=50.0)
    parser.add_argument("--rtt-ms", type=float, default=30.0)
    parser.add_argument("--connect-ms", type=float, default=0.0)
    parser.add_argument("--level", type=int, default=19)
    parser.add_argument("--out", default=None)
    parser.add_argument("--build-only", action="store_true", help="write --files-pkl and stop")
    args = parser.parse_args()
    if args.child:
        _child(args.child, args.lib, args.base, args.verify)
        return
    args.log_paths = False
    sys.path.insert(0, str(Path(args.candidate_src).resolve()))
    t0 = time.perf_counter()
    files, gz = _served_files(args)
    if args.build_only:
        print(f"{len(files)} files, {sum(map(len, files.values())) / 1e6:.0f} MB", flush=True)
        return
    if args.no_files:
        files = {path: body for path, body in files.items() if "/tel.v" not in path}
    columnar = [path for path in files if "/tel.v" in path]
    workdir = Path(tempfile.mkdtemp(prefix="tif1-p4-tls-"))
    tls = None
    if not args.plain:
        cert, key = _tls_files(workdir)
        args.ca_pem = str(cert)
        tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        tls.load_cert_chain(cert, key)
        tls.set_alpn_protocols(["http/1.1"])
    server = TlsCDN(files, gz, args, tls)
    server.start()
    scheme = "http" if args.plain else "https"
    base = f"{scheme}://127.0.0.1:{server.port}/gh/TracingInsights"
    print(
        f"serving {len(files)} files ({len(columnar)} columnar, "
        f"{sum(len(files[p]) for p in columnar) / 1e6:.2f} MB) on {base} "
        f"({time.perf_counter() - t0:.1f}s)",
        flush=True,
    )
    envs = {"control": _env_of(args.control_env), "candidate": _env_of(args.candidate_env)}
    srcs = {"control": args.control_src or args.candidate_src, "candidate": args.candidate_src}
    summary: dict[str, dict] = {}
    for workload in args.workloads.split(","):
        arms: dict[str, list[dict]] = {"control": [], "candidate": []}
        reps = 1 if args.verify else args.reps
        for i in range(reps):
            order = ("control", "candidate") if i % 2 == 0 else ("candidate", "control")
            for arm in order:
                arms[arm].append(_run(workload, srcs[arm], base, args, envs[arm], server))
        ctl, cand = arms["control"], arms["candidate"]
        traffic = {arm: recs[0].pop("traffic") for arm, recs in arms.items()}
        for recs in arms.values():
            for rec in recs[1:]:
                rec.pop("traffic", None)
        timed = next(k for k in (workload, "driver_tel_x4", "all_tel") if k in ctl[0])
        wins = sum(b["process_wall"] < a["process_wall"] for a, b in zip(ctl, cand, strict=True))
        step_wins = sum(b[timed] < a[timed] for a, b in zip(ctl, cand, strict=True))
        summary[workload] = {
            "control": _summarize(ctl),
            "candidate": _summarize(cand),
            "process_pairs_won": f"{wins}/{reps}",
            "step": timed,
            "step_pairs_won": f"{step_wins}/{reps}",
            "traffic": traffic,
        }
        line = f"[{args.lib}] {workload}"
        for arm in arms:
            s = summary[workload][arm]
            line += (
                f"\n  {arm:9s} process {s['process_wall']['median']:.0f}/"
                f"{s['process_wall']['min']:.0f}  {timed} {s[timed]['median']:.0f}/"
                f"{s[timed]['min']:.0f}"
            )
            for key in ("get_session", "dl_start", "dl_end", "dl_busy", "gather", "tail"):
                if key in s:
                    line += f"  {key} {s[key]['median']:.0f}"
            line += f"  niquests {s.get('niquests')}  rss {s['maxrss_mb']['median']:.0f}"
            line += f"  threads {s['threads']['median']:.0f}  traffic {traffic[arm]}"
        line += f"\n  pairs won: process {wins}/{reps}, {timed} {step_wins}/{reps}"
        if args.verify:
            same = {
                key: ctl[0].get(key) == cand[0].get(key)
                for key in ("digest", "digest_second", "cache_rows")
            }
            same["cold_equals_second"] = cand[0].get("digest") == cand[0].get("digest_second")
            summary[workload]["equal"] = same
            summary[workload]["cache_rows"] = [ctl[0].get("cache_rows"), cand[0].get("cache_rows")]
            line += f"\n  equal: {same}  rows {summary[workload]['cache_rows']}"
        print(line, flush=True)
    shutil.rmtree(workdir, ignore_errors=True)
    if args.out:
        Path(args.out).write_text(
            json.dumps({"lib": args.lib, "args": vars(args), "summary": summary}, indent=1) + "\n",
            encoding="utf-8",
        )


if __name__ == "__main__":
    main()

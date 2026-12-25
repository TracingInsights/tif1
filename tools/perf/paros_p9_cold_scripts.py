"""Paros P9: short cold scripts with the session bundle and the `tel.v3` files on.

    python tools/perf/paros_p9_cold_scripts.py --cache <primed cache> --files-cache out/p9_files.pkl \\
        --control-src <control>/src --candidate-src src --lib pandas --reps 8 \\
        --workloads results,fastest,fastest_each,four,chart --out p9.json

It serves the 2025 Bahrain race over TLS with the local CDN of `corinth_c10_cold_local.py`: the session
JSON files, the Stats files, `session.v1.bin`, every lap's `_tel.json` and the `tel.v3` files. Each run
is a new interpreter on an empty cache with the production cold path: first wave on, Ergast results on,
`TIF1_SESSION_BUNDLE=true`, `TIF1_TELEMETRY_COLUMNAR=true`, one CDN source, no hedging. Control and
candidate alternate (ABAB).

Workloads (what a short script does):

- `results`: `get_session` + `laps` + `results`;
- `fastest`: `load()` + `laps.pick_fastest().get_telemetry()`;
- `fastest_each`: `load()` + `laps.pick_drivers(d).pick_fastest().get_car_data()` for every driver;
- `four`: `load()` + `laps.pick_drivers(d).telemetry` for four drivers;
- `chart`: `tif1.charts.plot_speed_traces(...)` saved as a PNG (needs matplotlib).

Other modes:

- floor-only workloads `fat_bundle` and `side_file` (the paper question): the bundle with every driver's
  fastest lap inside (one request, more bytes for everybody), and the same laps as a second file
  requested beside the bundle (one more connection). They run the floor script only.
- `--log-paths`: the first run's timed request log (start, end in ms, connection, bytes, file).
- `--floor`: for each workload, a script without tif1's pipeline. The main thread imports tif1 and the
  frame library; threads fetch the files of the workload over `http.client` in the least number of
  round trips (the bundle, then the telemetry files) and decode them. It builds no frames.
- `--probe import[,profile]`: one candidate run per workload; prints who imports asyncio and niquests
  first (a stack on stderr), whether `Session._laps_from_session_bundle` answered, and with `profile` a
  cProfile of the workload (main thread).
- `--verify`: one cold run per arm with the cache kept, a second run of each tree on its own cache
  offline, and the control tree on the candidate's cache. It compares the digests of the frames.
- `--arms candidate`: one arm only (a survey); `--arms control,candidate,aa` adds an A/A arm (the
  control tree again, in the rotation), whose pairs against control show the noise.

`--connect-ms` delays the first answer of every new connection: the older harnesses open connections
for free, a real one costs two round trips (TCP, TLS 1.3).

Pitfalls: the first call builds the served files (gzip of 1,128 laps and the `tel.v3` encoder, about a
minute) and stores them in `--files-cache`; delete that file when an encoder changes. The server and
the client share the cores. The floor has no frames, no cache and no classification merge, so the gap
to it is not all removable. A tif1-native without the `tel_*` kernels makes tif1 read the lap JSON:
the child reports `columnar_native`.
"""

from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import os
import pickle
import shutil
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote, unquote

sys.path.insert(0, str(Path(__file__).resolve().parent))
import corinth_c10_cold_local as c10

YEAR, GP, SESSION = 2025, "Bahrain Grand Prix", "Race"
WORKLOADS = ("results", "fastest", "fastest_each", "four", "chart")
FOUR = ("VER", "LEC", "NOR", "PIA")
RACE = f"{c10.PREFIX}{YEAR}@main/{GP}/{SESSION}/"
MODULES = ("pandas", "numpy", "polars", "pyarrow", "niquests", "matplotlib", "asyncio", "ssl")


# -- served files ------------------------------------------------------------------


def _served_files(cache_dir: str, level: int) -> tuple[dict[str, bytes], set[str]]:
    """jsDelivr path -> body of everything the 2025 Bahrain race needs (JSON gzip, `.bin` as is)."""
    from tif1.cache import _decode_sqlite_value
    from tif1.core_utils.columnar_telemetry import encode_driver_files
    from tif1.core_utils.json_utils import decode_telemetry_payload

    event = f"{c10.PREFIX}{YEAR}@main/{GP}/"
    stats = f"{c10.STATS_PREFIX}{YEAR}/"
    plain = {
        path: body
        for path, body in c10._cache_files(cache_dir).items()
        if path.startswith((event, stats))
    }
    conn = sqlite3.connect(f"file:{Path(cache_dir).as_posix()}/cache.sqlite?mode=ro", uri=True)
    by_driver: dict[str, dict[int, bytes]] = defaultdict(dict)
    for driver, lap, data in conn.execute(
        "SELECT driver, lap, data FROM telemetry_cache WHERE year = ? AND gp = ? AND session = ?",
        (YEAR, quote(GP), SESSION),
    ):
        raw = _decode_sqlite_value(data)
        raw = raw if isinstance(raw, bytes) else raw.encode()
        by_driver[driver][lap] = b'{"tel":' + raw + b"}"
    conn.close()
    for driver, laps in by_driver.items():
        for lap, payload in laps.items():
            plain[f"{RACE}{driver}/{lap}_tel.json"] = payload
    gz = set(plain)
    with ThreadPoolExecutor(4) as pool:
        files = dict(zip(plain, pool.map(lambda body: gzip.compress(body, 6), plain.values())))

    def encode(item):
        driver, laps = item
        decoded = {lap: decode_telemetry_payload(p)["tel"] for lap, p in laps.items()}
        return {
            f"{RACE}{driver}/{name}": blob
            for name, blob in encode_driver_files(decoded, level=level).items()
        }

    with ThreadPoolExecutor(4) as pool:
        for encoded in pool.map(encode, by_driver.items()):
            files.update(encoded)
    bundles = c10._bundle_files([cache_dir])
    files.update({path: body for path, body in bundles.items() if path.startswith(event)})
    return files, gz


def _paper_files(files: dict[str, bytes], facts: dict, level: int) -> dict[str, bytes]:
    """Files that do not exist in any format yet, for the floor: the fastest laps as one file.

    `p9/fastest.raw` is every driver's fastest lap as a one-lap `tel.v3` file, joined;
    `p9/bundle_fat.raw` is the session bundle followed by those bytes. Only their sizes matter.
    """
    from tif1.core_utils.columnar_telemetry import encode_driver_files
    from tif1.core_utils.json_utils import decode_telemetry_payload

    blobs = []
    for code, number in facts["best"].items():
        payload = gzip.decompress(files[f"{RACE}{code}/{number}_tel.json"])
        encoded = encode_driver_files(
            {number: decode_telemetry_payload(payload)["tel"]}, level=level
        )
        blobs.extend(encoded.values())
    fastest = b"".join(blobs)
    return {
        f"{RACE}p9/fastest.raw": fastest,
        f"{RACE}p9/bundle_fat.raw": files[f"{RACE}session.v1.bin"] + fastest,
    }


def _plans(files: dict[str, bytes], facts: dict) -> dict[str, list[list[str]]]:
    bundle = [f"{RACE}session.v1.bin"]
    driver, lap = facts["fastest"]

    def lap_file(code: str, number: int) -> str:
        return f"{RACE}{code}/{number}_tel.json"

    four = sorted(path for path in files if "/tel.v3." in path and path.split("/")[-2] in FOUR)
    return {
        "results": [bundle],
        "fastest": [bundle, [lap_file(driver, lap)]],
        "fastest_each": [
            bundle,
            [lap_file(code, number) for code, number in facts["best"].items()],
        ],
        "four": [bundle, four],
        "chart": [bundle, [lap_file(code, facts["best"][code]) for code in facts["top2"]]],
        # Floor only (paper question): the fastest laps inside the bundle, or beside it.
        "fat_bundle": [[f"{RACE}p9/bundle_fat.raw"]],
        "side_file": [[*bundle, f"{RACE}p9/fastest.raw"]],
    }


# -- parent ----------------------------------------------------------------------


class _CDN(c10.LocalCDN):
    """The local CDN of Corinth C10 with a delay per new connection and a timed request log.

    `--connect-ms` delays the first answer of every new connection (TCP and TLS round trips). Each
    request is logged as `(start, end, connection, path, bytes)`, times in ms from the first request
    of a run; `timeline()` gives the in-flight maximum and the serial round trips.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.events: list[tuple[float, float, int, str, int]] = []

    async def _handle(self, reader, writer) -> None:
        if self.args.connect_ms:
            await asyncio.sleep(self.args.connect_ms / 1000)
        conn: dict = {}
        self.requests["connections"] += 1
        conn_id = self.requests["connections"]
        try:
            while True:
                line = await reader.readline()
                if not line:
                    return
                while True:
                    h = await reader.readline()
                    if h in (b"\r\n", b"\n", b""):
                        break
                t0 = time.perf_counter()
                parts = line.decode("latin-1").split()
                method = parts[0] if parts else "GET"
                key = unquote((parts[1] if len(parts) > 1 else "/").split("?")[0])
                body = self.files.get(key)
                await asyncio.sleep(self.args.rtt_ms / 1000)
                if body is None:
                    self.requests["404"] += 1
                    writer.write(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n"
                        b"Content-Type: text/plain\r\n\r\nnot found"
                    )
                    await writer.drain()
                    self.events.append((t0, time.perf_counter(), conn_id, key, -404))
                    continue
                kind = "bin" if key.endswith(".bin") else "json"
                if method == "HEAD":
                    self.requests["head"] += 1
                else:
                    self.requests[kind] += 1
                    self.requests[f"{kind}_bytes"] += len(body)
                head = [
                    "HTTP/1.1 200 OK",
                    f"Content-Length: {len(body)}",
                    "Content-Type: "
                    + ("application/octet-stream" if kind == "bin" else "application/json"),
                ]
                if key in self.gz:
                    head.append("Content-Encoding: gzip")
                writer.write(("\r\n".join(head) + "\r\n\r\n").encode())
                if method != "HEAD":
                    for i in range(0, len(body), 16384):
                        piece = body[i : i + 16384]
                        delay = self.pacer.reserve(len(piece), conn, self.args.conn_mbps * 1e6)
                        if delay > 0:
                            await asyncio.sleep(delay)
                        writer.write(piece)
                        await writer.drain()
                else:
                    await writer.drain()
                self.events.append((t0, time.perf_counter(), conn_id, key, len(body)))
        except (ConnectionError, asyncio.IncompleteReadError, ssl.SSLError):
            return
        finally:
            writer.close()

    def timeline(self) -> dict:
        """In-flight maximum, serial waves (requests that start after every earlier one ended)."""
        events = sorted(self.events)
        if not events:
            return {}
        origin = events[0][0]
        peak, waves, wave_end = 0, 0, -1.0
        for t0, _t1, *_rest in events:
            peak = max(peak, sum(1 for a, b, *_ in events if a <= t0 < b))
        for t0, t1, *_rest in events:
            if t0 >= wave_end:
                waves += 1
            wave_end = max(wave_end, t1) if t0 < wave_end else t1
        rows = [
            f"{1000 * (t0 - origin):7.1f} {1000 * (t1 - origin):7.1f} c{conn:<2d} {size:>8d} "
            + key.rsplit("/", 2)[-2]
            + "/"
            + key.rsplit("/", 1)[-1]
            for t0, t1, conn, key, size in events
        ]
        return {
            "in_flight_max": peak,
            "serial_waves": waves,
            "span_ms": round(1000 * (max(event[1] for event in events) - origin), 1),
            "rows": rows,
        }


CHILD = str(Path(__file__).resolve().with_name("paros_p9_child.py"))


def _spawn(args_child: list[str], env: dict, label: str) -> tuple[dict, float, str]:
    cmd = [sys.executable, CHILD, *args_child]
    t_launch = time.time()
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, capture_output=True, text=True, env=env, check=False)
    wall = (time.perf_counter() - t0) * 1000
    if proc.returncode != 0:
        raise RuntimeError(f"{label} failed: {proc.stderr[-3000:]}")
    rec = json.loads(proc.stdout.strip().splitlines()[-1])
    rec["process_wall"] = round(wall, 2)
    t_child = rec.pop("t_child", None)
    if t_child is not None:
        rec["startup"] = round((t_child - t_launch) * 1000, 2)
        exits = [line for line in proc.stderr.splitlines() if line.startswith("C10_EXIT ")]
        if exits:
            t_exit = float(exits[-1].split()[1])
            rec["exit_hooks"] = round((t_exit - t_child) * 1000 - rec["in_process_total"], 2)
    return rec, wall, proc.stderr


def _env(src_dir: str, cache_dir: str, ca_pem: Path | None, extra: dict[str, str]) -> dict:
    env = dict(
        os.environ,
        TIF1_CACHE_DIR=cache_dir,
        TIF1_CDN_HEDGE="false",
        TIF1_SESSION_BUNDLE="true",
        TIF1_TELEMETRY_COLUMNAR="true",
        MPLBACKEND="Agg",
        PYTHONPATH=str(Path(src_dir).resolve()),
    )
    env.pop("TIF1_OFFLINE_MODE", None)
    if ca_pem is None:
        env["TIF1_OFFLINE_MODE"] = "true"
    else:
        env["C10_CA_PEM"] = str(ca_pem)
    env.update(extra)
    return env


def _run_child(workload, lib, src_dir, base, verify, ca_pem, extra, keep=None) -> dict:
    cache_dir = keep or tempfile.mkdtemp(prefix="tif1-p9-cold-")
    cmd = ["run", workload, lib, base or "-"] + (["verify"] if verify else [])
    try:
        rec, _wall, _err = _spawn(cmd, _env(src_dir, cache_dir, ca_pem, extra), workload)
    finally:
        if keep is None:
            shutil.rmtree(cache_dir, ignore_errors=True)
    return rec


def _cache_size(folder: str) -> float:
    return round(sum(p.stat().st_size for p in Path(folder).glob("*") if p.is_file()) / 1e6, 2)


def _verify(args, workload, base, cert, env_of) -> dict:
    """Cold digests of both arms, their second (offline) runs, and control on the candidate's cache."""
    out: dict[str, object] = {}
    folders = {}
    for arm in ("control", "candidate"):
        src = args.control_src if arm == "control" else args.candidate_src
        extra = env_of(args.control_env if arm == "control" else args.candidate_env)
        folders[arm] = tempfile.mkdtemp(prefix=f"tif1-p9-{arm}-")
        cold = _run_child(workload, args.lib, src, base, True, cert, extra, folders[arm])
        out[f"{arm}_cold"] = cold.get("digest", cold.get("png_bytes"))
        out[f"{arm}_cache_mb"] = _cache_size(folders[arm])
        warm = _run_child(workload, args.lib, src, "", True, None, extra, folders[arm])
        out[f"{arm}_warm"] = warm.get("digest", warm.get("png_bytes"))
    cross = _run_child(
        workload, args.lib, args.control_src, "", True, None, {}, folders["candidate"]
    )
    out["control_on_candidate_cache"] = cross.get("digest", cross.get("png_bytes"))
    for folder in folders.values():
        shutil.rmtree(folder, ignore_errors=True)
    out["equal"] = (
        out["control_cold"] == out["candidate_cold"]
        and out["control_warm"] == out["candidate_warm"] == out["control_on_candidate_cache"]
    )
    return out


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--floor", action="store_true", help="also run the floor script")
    parser.add_argument("--lib", default="pandas", choices=["pandas", "polars"])
    parser.add_argument("--reps", type=int, default=8)
    parser.add_argument("--cache", default="")
    parser.add_argument("--files-cache", default="", help="pickle of the served files (kept)")
    parser.add_argument("--control-src", required=False)
    parser.add_argument("--candidate-src", default="src")
    parser.add_argument("--arms", default="control,candidate")
    parser.add_argument("--candidate-env", default="")
    parser.add_argument("--control-env", default="")
    parser.add_argument("--workloads", default=",".join(WORKLOADS))
    parser.add_argument("--link-mbps", type=float, default=100.0, help="link MB/s")
    parser.add_argument("--conn-mbps", type=float, default=50.0, help="per-connection MB/s")
    parser.add_argument("--rtt-ms", type=float, default=30.0, help="first-byte delay")
    parser.add_argument("--level", type=int, default=19)
    parser.add_argument(
        "--connect-ms", type=float, default=0.0, help="delay of a new connection (2 x RTT is real)"
    )
    parser.add_argument("--log-paths", action="store_true", help="print the first run's requests")
    parser.add_argument("--out", default=None)
    parser.add_argument("--build-only", action="store_true", help="write --files-cache and stop")
    parser.add_argument("--probe", default="", help="P9_PROBE for one candidate run per workload")
    args = parser.parse_args()

    def env_of(text: str) -> dict[str, str]:
        return dict(item.split("=", 1) for item in text.split(",") if item)

    sys.path.insert(0, str(Path(args.candidate_src).resolve()))
    t0 = time.perf_counter()
    stored = Path(args.files_cache) if args.files_cache else None
    if stored is not None and stored.exists():
        files, gz, facts = pickle.loads(stored.read_bytes())
    else:
        files, gz = _served_files(args.cache, args.level)
        facts_env = dict(
            os.environ,
            TIF1_CACHE_DIR=args.cache,
            TIF1_OFFLINE_MODE="true",
            PYTHONPATH=str(Path(args.candidate_src).resolve()),
        )
        facts, _wall, _err = _spawn(["facts"], facts_env, "facts")
        facts.pop("process_wall", None)
        if stored is not None:
            stored.parent.mkdir(parents=True, exist_ok=True)
            stored.write_bytes(pickle.dumps((files, gz, facts)))
    kinds: dict[str, list[int]] = defaultdict(list)
    for path, body in files.items():
        name = path.rsplit("/", 1)[-1]
        kind = (
            "tel.v3" if name.startswith("tel.v3.") else "lap json" if name.endswith("_tel.json")
            else name if path.startswith(RACE) else "other"
        )  # fmt: skip
        kinds[kind].append(len(body))
    print(
        "served: "
        + ", ".join(f"{kind} {len(v)} files {sum(v) / 1e3:.1f} KB" for kind, v in kinds.items()),
        flush=True,
    )
    files.update(_paper_files(files, facts, args.level))
    plans = _plans(files, facts)
    for name, stages in plans.items():
        missing = [path for stage in stages for path in stage if path not in files]
        if missing:
            raise SystemExit(f"plan {name}: not served: {missing[:3]}")
        print(
            f"plan {name}: "
            + " + ".join(
                f"{len(stage)} files {sum(len(files[p]) for p in stage) / 1e3:.1f} KB"
                for stage in stages
            ),
            flush=True,
        )
    if args.build_only:
        print(f"facts: {facts}", flush=True)
        return
    workdir = Path(tempfile.mkdtemp(prefix="tif1-p9-tls-"))
    cert, key = c10._tls_files(workdir)
    plan_path = workdir / "plans.json"
    plan_path.write_text(json.dumps(plans), encoding="utf-8")
    tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    tls.load_cert_chain(cert, key)
    tls.set_alpn_protocols(["http/1.1"])
    server = _CDN(files, gz, args, tls)
    server.start()
    base = f"https://127.0.0.1:{server.port}/gh/TracingInsights"
    print(f"serving {len(files)} files on {base} ({time.perf_counter() - t0:.1f}s)", flush=True)

    arm_names = [arm for arm in args.arms.split(",") if arm]
    summary: dict[str, dict] = {}
    for workload in args.workloads.split(","):
        if args.probe:
            scratch = tempfile.mkdtemp(prefix="tif1-p9-probe-")
            env = _env(args.candidate_src, scratch, cert, env_of(args.candidate_env))
            env["P9_PROBE"] = args.probe
            rec, _wall, err = _spawn(["run", workload, args.lib, base], env, workload)
            shutil.rmtree(env["TIF1_CACHE_DIR"], ignore_errors=True)
            print(f"[{args.lib}] {workload} probe {rec}\n{err}", flush=True)
            continue
        if args.verify:
            summary[workload] = _verify(args, workload, base, cert, env_of)
            print(f"[{args.lib}] {workload:13s} verify {summary[workload]}", flush=True)
            continue
        arms: dict[str, list[dict]] = {arm: [] for arm in arm_names}
        traffic: dict[str, list[dict]] = {arm: [] for arm in arm_names}
        floors: list[dict] = []
        floor_only = workload not in WORKLOADS
        for i in range(args.reps):
            order = arm_names if i % 2 == 0 else arm_names[::-1]
            for arm in () if floor_only else order:
                control_like = arm in ("control", "aa")
                src = args.control_src if control_like else args.candidate_src
                extra = env_of(args.control_env if control_like else args.candidate_env)
                server.requests.clear()
                server.log.clear()
                server.events.clear()
                rec = _run_child(workload, args.lib, src, base, False, cert, extra)
                line = server.timeline()
                rec["in_flight_max"] = line.get("in_flight_max", 0)
                rec["serial_waves"] = line.get("serial_waves", 0)
                rec["net_span_ms"] = line.get("span_ms", 0.0)
                if args.log_paths and i == 0:
                    print(
                        f"--- {workload} {arm} timeline:\n  " + "\n  ".join(line["rows"]),
                        flush=True,
                    )
                arms[arm].append(rec)
                traffic[arm].append(dict(server.requests))
            if args.floor or floor_only:
                server.requests.clear()
                server.events.clear()
                env = _env(args.candidate_src, str(workdir), cert, {})
                cmd = ["floor", workload, args.lib, base, str(plan_path)]
                rec, _wall, _err = _spawn(cmd, env, "floor")
                rec["connections"] = server.requests.get("connections", 0)
                line = server.timeline()
                rec["in_flight_max"] = line.get("in_flight_max", 0)
                rec["serial_waves"] = line.get("serial_waves", 0)
                floors.append(rec)
        entry: dict[str, object] = {}
        line = f"[{args.lib}] {workload:13s}"
        if floor_only:
            arm_names_here: list[str] = []
        else:
            arm_names_here = arm_names
        for arm in arm_names_here:
            entry[arm] = c10._summarize(arms[arm])
            entry[f"traffic_{arm}"] = traffic[arm][0]
            entry[f"runs_{arm}"] = arms[arm]
            wall = entry[arm]["process_wall"]
            line += f" {arm} {wall['median']:.0f}/{wall['min']:.0f}"
        for other in ("candidate", "aa"):
            if "control" in arm_names_here and other in arm_names_here:
                a, b = arms["control"], arms[other]
                wins = sum(y["process_wall"] < x["process_wall"] for x, y in zip(a, b, strict=True))
                entry[f"{other}_faster_pairs"] = f"{wins}/{args.reps}"
                line += f" {other}-faster {wins}/{args.reps}"
        if floors:
            entry["floor"] = c10._summarize(floors)
            entry["runs_floor"] = floors
            wall = entry["floor"]["process_wall"]
            line += f" floor {wall['median']:.0f}/{wall['min']:.0f}"
        summary[workload] = entry
        print(line, flush=True)
        for arm in arm_names_here:
            steps = {
                k: v["median"]
                for k, v in entry[arm].items()
                if k not in ("process_wall", "threads")
            }
            last = arms[arm][-1]
            print(
                f"    {arm}: {steps} modules={last.get('modules')} "
                f"columnar_native={last.get('columnar_native')} traffic={traffic[arm][0]}",
                flush=True,
            )
        if floors:
            print(f"    floor: { {k: v['median'] for k, v in entry['floor'].items()} }", flush=True)
    shutil.rmtree(workdir, ignore_errors=True)
    if args.out:
        Path(args.out).write_text(
            json.dumps({"lib": args.lib, "args": vars(args), "summary": summary}, indent=1) + "\n",
            encoding="utf-8",
        )


if __name__ == "__main__":
    main()

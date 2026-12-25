"""Paros P5: time each laps-per-file choice of the columnar telemetry files on a local CDN model.

    $PY tools/perf/paros_p5_chunks.py --files $C/out/p5 --links fast,home --rtts 15,30,100 --out P5_chunks.json
    $PY tools/perf/paros_p5_chunks.py --files $C/out/p5 --links home --rtts 30 --slow-start --handshake 2
    $PY tools/perf/paros_p5_chunks.py --files $C/out/p5 --cache $R/cache/warm --tif1 --links fast --rtts 30

Needs the files of `paros_p5_encode.py` (2025 Bahrain race). Two modes:

- the floor (default; `--floor-workloads`, `--floor-variants` pick cells, `--aa` adds the ten-lap files
  again as `10aa`, an A/A arm; each cell prints how many runs beat the ten-lap cell of the same round): a client without tif1's pipeline downloads the files of a workload on at most
  `--conns` plain `http.client` connections and decodes each body in the thread that fetched it
  (`decode_driver_file`, native kernels). Workloads: `lap` (one lap of VER), `driver` (VER), `four`
  (VER, LEC, NOR, PIA), `all`. Variants: 5, 10, 20 laps per file, `driver` (one file per driver),
  `session` (one file: the driver files in a row behind an index; the client downloads all of it and
  decodes only the drivers it needs), and `json` (today's gzipped lap files, for `lap` and `driver`).
- `--tif1`: today's tif1 (`driver_tel`, `all_tel` of `corinth_c8_cold_local.py`, fresh process, empty
  cache) with `COLUMNAR_CHUNK_LAPS` set to 5, 10, 20 or one file per driver in the child process.

The server is the token-bucket model of `corinth_c8_cold_local.py` (link and per-connection rate, a
fixed delay before the first byte) with two additions that are off by default: `--handshake N` delays the
first request of a connection by N round trips (TCP and TLS 1.3: 2), and `--slow-start` lets a
connection send 10 segments (14,600 bytes) in its first round trip and grow by what it sent, per round
trip, until it reaches its rate.

Pitfalls: client and server share the cores of the machine; one child process per link setting runs every
cell, so imports are not in the numbers; the model has no packet loss and no HTTP/2.
"""

import argparse
import asyncio
import gzip
import http.client
import json
import os
import pickle
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote, unquote

sys.path.insert(0, str(Path(__file__).resolve().parent))

YEAR, GP, SESSION = 2025, "Bahrain Grand Prix", "Race"
PREFIX = "/gh/TracingInsights/"
LINKS = {"fast": (100.0, 50.0), "home": (8.0, 6.0)}
FOUR = ("VER", "LEC", "NOR", "PIA")
CHUNKS = {"5": 5, "10": 10, "20": 20, "driver": 10**6}
INIT_CWND = 14600


class ModelCDN:
    """HTTP/1.1 keep-alive server with a link bucket, a bucket per connection and optional slow start."""

    def __init__(self, files: dict[str, bytes], gz: set[str] | None = None) -> None:
        self.files = files
        self.gz = gz or set()
        self.cfg = {"rtt": 0.03, "link": 100e6, "conn": 50e6, "slow_start": False, "handshake": 0.0}
        self.link_free = 0.0
        self.lock = threading.Lock()
        self.requests: dict[str, int] = {}
        self.loop = asyncio.new_event_loop()
        self.port = 0

    def start(self) -> None:
        ready = threading.Event()

        def run() -> None:
            asyncio.set_event_loop(self.loop)
            server = self.loop.run_until_complete(
                asyncio.start_server(self._handle, "127.0.0.1", 0, backlog=512)
            )
            self.port = server.sockets[0].getsockname()[1]
            ready.set()
            self.loop.run_forever()

        threading.Thread(target=run, daemon=True).start()
        ready.wait()

    def _link(self, nbytes: int, now: float) -> float:
        with self.lock:
            self.link_free = max(self.link_free, now) + nbytes / self.cfg["link"]
            return self.link_free

    async def _send(self, writer, body: bytes, conn: dict) -> None:
        cfg = self.cfg
        cap = max(INIT_CWND, cfg["conn"] * cfg["rtt"])
        sent = 0
        while sent < len(body):
            now = time.monotonic()
            if cfg["slow_start"] and conn["cwnd"] < cap:
                piece = body[sent : sent + int(conn["cwnd"])]
                delay = self._link(len(piece), now) - now
                if delay > 0:
                    await asyncio.sleep(delay)
                writer.write(piece)
                await writer.drain()
                sent += len(piece)
                conn["cwnd"] = min(cap, conn["cwnd"] + len(piece))
                conn["free"] = time.monotonic()
                if sent < len(body):
                    await asyncio.sleep(cfg["rtt"])
                continue
            piece = body[sent : sent + 16384]
            conn["free"] = max(conn["free"], now) + len(piece) / cfg["conn"]
            delay = max(self._link(len(piece), now), conn["free"]) - now
            if delay > 0:
                await asyncio.sleep(delay)
            writer.write(piece)
            await writer.drain()
            sent += len(piece)

    async def _handle(self, reader, writer) -> None:
        conn = {"free": 0.0, "cwnd": float(INIT_CWND), "new": True}
        try:
            while True:
                line = await reader.readline()
                if not line:
                    return
                while (await reader.readline()) not in (b"\r\n", b"\n", b""):
                    pass
                parts = line.decode("latin-1").split()
                key = unquote((parts[1] if len(parts) > 1 else "/").split("?")[0])
                body = self.files.get(key)
                cfg = self.cfg
                await asyncio.sleep(cfg["rtt"] * (1 + (cfg["handshake"] if conn["new"] else 0)))
                conn["new"] = False
                if body is None:
                    self.requests["404"] = self.requests.get("404", 0) + 1
                    writer.write(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n"
                        b"Content-Type: text/plain\r\n\r\nnot found"
                    )
                    await writer.drain()
                    continue
                kind = "bin" if key.endswith(".bin") else "other"
                self.requests[kind] = self.requests.get(kind, 0) + 1
                self.requests["bytes"] = self.requests.get("bytes", 0) + len(body)
                head = ["HTTP/1.1 200 OK", f"Content-Length: {len(body)}"]
                head.append(
                    "Content-Type: "
                    + ("application/json" if key.endswith(".json") else "application/octet-stream")
                )
                if key in self.gz:
                    head.append("Content-Encoding: gzip")
                writer.write(("\r\n".join(head) + "\r\n\r\n").encode())
                await self._send(writer, body, conn)
        except (ConnectionError, asyncio.IncompleteReadError):
            return
        finally:
            writer.close()

    def configure(self, link: str, rtt_ms: float, *, slow_start: bool, handshake: float) -> None:
        link_mbps, conn_mbps = LINKS[link]
        self.cfg = {
            "rtt": rtt_ms / 1000,
            "link": link_mbps * 1e6,
            "conn": conn_mbps * 1e6,
            "slow_start": slow_start,
            "handshake": handshake,
        }


# -- the floor client -------------------------------------------------------------


def floor_child(job_path: str) -> None:
    """Child: run every cell `reps` times, the cells in turn, and print the measurements."""
    from tif1.core_utils import json_utils
    from tif1.core_utils.columnar_telemetry import decode_driver_file

    if not json_utils.native_columnar_decoder_available():
        raise SystemExit("tif1-native has no tel_* kernels: install 0.3.0")
    job = json.loads(Path(job_path).read_text(encoding="utf-8"))
    port, conns = job["port"], job["conns"]

    def decode(kind: str, body: bytes) -> int:
        if kind == "json":
            return len(json_utils.decode_telemetry_payload(gzip.decompress(body))["tel"])
        return len(decode_driver_file(body))

    def run(cell: dict) -> dict:
        local = threading.local()
        opened: list[http.client.HTTPConnection] = []

        def one(path: str) -> tuple[float, float, int]:
            if not hasattr(local, "conn"):
                local.conn = http.client.HTTPConnection("127.0.0.1", port)
                opened.append(local.conn)
            local.conn.request("GET", quote(path))
            answer = local.conn.getresponse()
            body = answer.read()
            if answer.status != 200:
                raise SystemExit(f"{path}: {answer.status}")
            arrived = time.perf_counter()
            decode(cell["kind"], body)
            return arrived, time.perf_counter() - arrived, len(body)

        t0 = time.perf_counter()
        with ThreadPoolExecutor(min(conns, len(cell["paths"]))) as pool:
            done = list(pool.map(one, cell["paths"]))
        decode_s = sum(d[1] for d in done)
        wall = time.perf_counter() - t0
        for conn in opened:
            conn.close()
        return {
            "wall": wall,
            "last_body": max(d[0] for d in done) - t0,
            "decode": decode_s,
            "bytes": sum(d[2] for d in done),
            "requests": len(done),
        }

    def run_session(cell: dict) -> dict:
        t0 = time.perf_counter()
        conn = http.client.HTTPConnection("127.0.0.1", port)
        conn.request("GET", quote(cell["paths"][0]))
        answer = conn.getresponse()
        body = answer.read()
        if answer.status != 200:
            raise SystemExit(f"{cell['paths'][0]}: {answer.status}")
        arrived = time.perf_counter()

        def part(piece: list[int]) -> float:
            t1 = time.perf_counter()
            decode_driver_file(body[piece[0] : piece[0] + piece[1]])
            return time.perf_counter() - t1

        with ThreadPoolExecutor(min(conns, len(cell["slices"]))) as pool:
            decode_s = sum(pool.map(part, cell["slices"]))
        wall = time.perf_counter() - t0
        conn.close()
        return {
            "wall": wall,
            "last_body": arrived - t0,
            "decode": decode_s,
            "bytes": len(body),
            "requests": 1,
        }

    cells = job["cells"]
    for cell in cells:  # one warm-up of the decoders and the thread start
        if cell["workload"] == "lap":
            (run_session if cell["slices"] is not None else run)(cell)
    out = []
    for rep in range(job["reps"]):
        for shift in range(len(cells)):
            index = (shift + rep) % len(cells)
            cell = cells[index]
            if cell["workload"] == "all" and rep >= job["reps_all"]:
                continue
            result = (run_session if cell["slices"] is not None else run)(cell)
            out.append({"cell": index, "rep": rep, **result})
    print(json.dumps(out))


def build_cells(
    folder: Path, lap: int, only_workloads: str = "", only_variants: str = "", aa: bool = False
) -> tuple[dict[str, bytes], list[dict]]:
    """The served files (`/p5/<variant>/...`) and the cells (workload, variant, paths)."""
    variants = pickle.loads((folder / f"files_{SESSION}.pkl").read_bytes())
    meta = pickle.loads((folder / f"json_{SESSION}.pkl").read_bytes())
    laps: dict[str, list[int]] = meta["laps"]
    drivers = sorted(laps)
    served: dict[str, bytes] = {}
    for variant, encoded in variants.items():
        for name, body in encoded.items():
            served[f"/p5/{variant}/{name}"] = body
    for name, body in meta["json_gz"].items():
        served[f"/p5/json/{name}"] = body
    offsets: dict[str, list[int]] = {}
    session_body = bytearray()
    for driver in drivers:
        body = variants["driver"][f"{driver}/1"]
        offsets[driver] = [len(session_body), len(body)]
        session_body += body
    served["/p5/session/session"] = bytes(session_body)
    lap = lap if lap in laps["VER"] else laps["VER"][len(laps["VER"]) // 2]
    wanted = {
        "lap": {"VER": [lap]},
        "driver": {"VER": laps["VER"]},
        "four": {d: laps[d] for d in FOUR},
        "all": laps,
    }
    cells: list[dict] = []
    for workload, need in wanted.items():
        for variant, size in CHUNKS.items():
            paths = sorted(
                {
                    f"/p5/{variant}/{d}/{(n - 1) // size * size + 1}"
                    for d, ns in need.items()
                    for n in ns
                }
            )
            cells.append(
                {
                    "workload": workload,
                    "variant": variant,
                    "kind": "bin",
                    "paths": paths,
                    "slices": None,
                }
            )
        cells.append(
            {
                "workload": workload,
                "variant": "session",
                "kind": "bin",
                "paths": ["/p5/session/session"],
                "slices": [offsets[d] for d in need],
            }
        )
        if workload in ("lap", "driver") and meta["json_gz"]:
            paths = [f"/p5/json/VER/{n}" for n in need["VER"]]
            cells.append(
                {
                    "workload": workload,
                    "variant": "json",
                    "kind": "json",
                    "paths": paths,
                    "slices": None,
                }
            )
    if aa:  # an A/A arm: the ten-lap files again under another name
        cells.extend([{**c, "variant": "10aa"} for c in cells if c["variant"] == "10"])
    if only_workloads:
        cells = [c for c in cells if c["workload"] in only_workloads.split(",")]
    if only_variants:
        cells = [c for c in cells if c["variant"] in only_variants.split(",")]
    return served, cells


def run_floor(args: argparse.Namespace) -> dict:
    served, cells = build_cells(
        Path(args.files), args.lap, args.floor_workloads, args.floor_variants, args.aa
    )
    server = ModelCDN(served)
    server.start()
    summary: dict = {"args": vars(args), "cells": [], "configs": {}}
    for cell in cells:
        size = sum(len(served[p]) for p in cell["paths"])
        summary["cells"].append(
            {
                "workload": cell["workload"],
                "variant": cell["variant"],
                "requests": len(cell["paths"]),
                "bytes": size,
            }
        )
    workloads = list(dict.fromkeys(c["workload"] for c in cells))
    variants = list(dict.fromkeys(c["variant"] for c in cells))
    print("requests and KB:")
    for workload in workloads:
        row = [c for c in summary["cells"] if c["workload"] == workload]
        print(
            f"  {workload:7s}"
            + "".join(f"  {c['variant']}: {c['requests']} / {c['bytes'] / 1e3:.0f}" for c in row)
        )
    with tempfile.TemporaryDirectory() as folder:
        for link in args.links.split(","):
            for rtt in [float(x) for x in args.rtts.split(",")]:
                server.configure(link, rtt, slow_start=args.slow_start, handshake=args.handshake)
                job = Path(folder) / "job.json"
                job.write_text(
                    json.dumps(
                        {
                            "port": server.port,
                            "conns": args.conns,
                            "reps": args.reps,
                            "reps_all": args.reps_all,
                            "cells": cells,
                        }
                    ),
                    encoding="utf-8",
                )
                env = dict(os.environ)
                env.pop("TIF1_OFFLINE_MODE", None)
                done = subprocess.run(
                    [sys.executable, __file__, "--floor-child", str(job)],
                    capture_output=True,
                    text=True,
                    env=env,
                    check=False,
                )
                if done.returncode:
                    raise SystemExit(done.stderr[-3000:] + done.stdout[-500:])
                results = json.loads(done.stdout.strip().splitlines()[-1])
                tag = f"{link} rtt{rtt:g}" + (" slowstart" if args.slow_start else "")
                tag += f" hs{args.handshake:g} conns{args.conns}"
                table: dict = {}
                index_of = {(c["workload"], c["variant"]): i for i, c in enumerate(cells)}
                for index, cell in enumerate(cells):
                    mine = [r for r in results if r["cell"] == index]
                    base_index = index_of.get((cell["workload"], "10"))
                    base = {r["rep"]: r["wall"] for r in results if r["cell"] == base_index}
                    wins = sum(r["wall"] < base[r["rep"]] for r in mine if r["rep"] in base)
                    table[f"{cell['workload']}/{cell['variant']}"] = {
                        "faster_than_10": f"{wins}/{sum(r['rep'] in base for r in mine)}",
                        "walls": [round(1000 * r["wall"], 1) for r in mine],
                        "wall": round(1000 * statistics.median(r["wall"] for r in mine), 1),
                        "min": round(1000 * min(r["wall"] for r in mine), 1),
                        "download": round(
                            1000 * statistics.median(r["last_body"] for r in mine), 1
                        ),
                        "decode_sum": round(1000 * statistics.median(r["decode"] for r in mine), 1),
                        "n": len(mine),
                    }
                summary["configs"][tag] = table
                print(f"\n{tag}: median wall ms (download ms) [runs faster than 10 laps]")
                print("  workload " + "".join(f"{v:>21s}" for v in variants))
                for workload in workloads:
                    line = f"  {workload:8s} "
                    for variant in variants:
                        cell = table.get(f"{workload}/{variant}")
                        line += (
                            f"{cell['wall']:7.0f} ({cell['download']:5.0f}) [{cell['faster_than_10']:>4s}]"
                            if cell
                            else " " * 21
                        )
                    print(line, flush=True)
    return summary


# -- today's tif1 with another chunk size ------------------------------------------


def tif1_child(workload: str, chunk: int, base: str, lib: str) -> None:
    from tif1.core_utils import constants, json_utils

    if not json_utils.native_columnar_decoder_available():
        raise SystemExit("tif1-native has no tel_* kernels: install 0.3.0")
    constants.COLUMNAR_CHUNK_LAPS = chunk
    import corinth_c8_cold_local as harness

    harness._child(workload, lib, base, False)


def session_files(cache: str) -> tuple[dict[str, bytes], set[str]]:
    """The session's JSON files (not the laps) as the CDN serves them, gzipped."""
    from tif1.cache import _decode_sqlite_value

    conn = sqlite3.connect(f"file:{Path(cache) / 'cache.sqlite'}?mode=ro", uri=True)
    files: dict[str, bytes] = {}
    for key, data in conn.execute("SELECT key, data FROM cache WHERE key LIKE ?", (f"{YEAR}/%",)):
        rest = unquote(key.partition("/")[2])
        if not rest.startswith(f"{GP}/{SESSION}/"):
            continue
        raw = _decode_sqlite_value(data)
        raw = raw if isinstance(raw, bytes) else raw.encode()
        files[f"{PREFIX}{YEAR}@main/{rest}"] = gzip.compress(raw, 6)
    conn.close()
    return files, set(files)


def run_tif1(args: argparse.Namespace) -> dict:
    from tif1.core_utils.constants import COLUMNAR_FORMAT_VERSION

    variants = pickle.loads((Path(args.files) / f"files_{SESSION}.pkl").read_bytes())
    files, gz = session_files(args.cache)
    server = ModelCDN(dict(files), gz)
    server.start()
    base = f"http://127.0.0.1:{server.port}/gh/TracingInsights"
    summary: dict = {"args": vars(args), "configs": {}}
    workloads = args.workloads.split(",")
    names = args.variants.split(",")
    for link in args.links.split(","):
        for rtt in [float(x) for x in args.rtts.split(",")]:
            server.configure(link, rtt, slow_start=args.slow_start, handshake=args.handshake)
            runs: dict[str, list[dict]] = {}
            for rep in range(args.reps):
                order = names if rep % 2 == 0 else names[::-1]
                for workload in workloads:
                    for variant in order:
                        served = dict(files)
                        version = COLUMNAR_FORMAT_VERSION  # the name this tree's reader asks for
                        for name, body in variants[variant].items():
                            driver, first = name.split("/")
                            served[
                                f"{PREFIX}{YEAR}@main/{GP}/{SESSION}/{driver}/tel.v{version}.{first}.bin"
                            ] = body
                        server.files = served
                        server.requests = {}
                        cache_dir = tempfile.mkdtemp(prefix="tif1-p5-cold-")
                        env = dict(
                            os.environ,
                            TIF1_CACHE_DIR=cache_dir,
                            TIF1_CDN_FIRST_WAVE="false",
                            TIF1_CDN_HEDGE="false",
                            TIF1_ERGAST_RESULTS="false",
                            TIF1_TELEMETRY_COLUMNAR="true",
                        )
                        env.pop("TIF1_OFFLINE_MODE", None)
                        command = [sys.executable, __file__, "--tif1-child", workload]
                        command += [
                            "--chunk",
                            str(CHUNKS[variant]),
                            "--base",
                            base,
                            "--lib",
                            args.lib,
                        ]
                        t0 = time.perf_counter()
                        done = subprocess.run(
                            command, capture_output=True, text=True, env=env, check=False
                        )
                        wall = 1000 * (time.perf_counter() - t0)
                        shutil.rmtree(cache_dir, ignore_errors=True)
                        if done.returncode:
                            raise SystemExit(done.stderr[-3000:])
                        record = json.loads(done.stdout.strip().splitlines()[-1])
                        record["process_wall"] = wall
                        record["traffic"] = dict(server.requests)
                        runs.setdefault(f"{workload}/{variant}", []).append(record)
            tag = f"tif1 {args.lib} {link} rtt{rtt:g}" + (" slowstart" if args.slow_start else "")
            table = {}
            print(
                f"\n{tag}: median process wall ms / the telemetry step ms / requests bin, other, 404"
            )
            for key, records in runs.items():
                step = key.split("/")[0]
                traffic = records[0]["traffic"]
                table[key] = {
                    "process_wall": round(statistics.median(r["process_wall"] for r in records), 1),
                    "min": round(min(r["process_wall"] for r in records), 1),
                    "step": round(statistics.median(r[step] for r in records), 1),
                    "traffic": traffic,
                    "n": len(records),
                }
                print(
                    f"  {key:20s} {table[key]['process_wall']:7.0f} / {table[key]['step']:7.0f} / "
                    f"{traffic.get('bin', 0)}, {traffic.get('other', 0)}, {traffic.get('404', 0)}",
                    flush=True,
                )
            summary["configs"][tag] = table
    return summary


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--files", help="folder that paros_p5_encode.py wrote")
    parser.add_argument("--cache", help="primed cache (only --tif1)")
    parser.add_argument("--links", default="fast,home")
    parser.add_argument("--rtts", default="30")
    parser.add_argument("--conns", type=int, default=16)
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--reps-all", type=int, default=2)
    parser.add_argument("--lap", type=int, default=30)
    parser.add_argument("--slow-start", action="store_true")
    parser.add_argument(
        "--handshake", type=float, default=0.0, help="round trips before the first request"
    )
    parser.add_argument(
        "--floor-workloads", default="", help="floor: only these (lap,driver,four,all)"
    )
    parser.add_argument(
        "--floor-variants", default="", help="floor: only these (5,10,20,driver,session,json)"
    )
    parser.add_argument(
        "--aa", action="store_true", help="floor: add the ten-lap files again as 10aa"
    )
    parser.add_argument("--tif1", action="store_true")
    parser.add_argument("--workloads", default="driver_tel,all_tel")
    parser.add_argument("--variants", default="5,10,20,driver")
    parser.add_argument("--lib", default="pandas", choices=["pandas", "polars"])
    parser.add_argument("--out")
    parser.add_argument("--floor-child")
    parser.add_argument("--tif1-child")
    parser.add_argument("--chunk", type=int, default=10)
    parser.add_argument("--base", default="")
    args = parser.parse_args()
    if args.floor_child:
        floor_child(args.floor_child)
        return
    if args.tif1_child:
        tif1_child(args.tif1_child, args.chunk, args.base, args.lib)
        return
    summary = run_tif1(args) if args.tif1 else run_floor(args)
    if args.out:
        Path(args.out).write_text(json.dumps(summary, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()

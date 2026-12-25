"""Paros P7: cold runs against a local HTTPS CDN that publishes the new files or not.

The live CDN has no ``formats.v1.json``, no ``session.v1.bin`` and no ``tel.v3`` files, so this
harness serves a season itself over TLS, as ``corinth_c10_cold_local.py`` does (its certificate, its
pacing and its file loaders are reused): the session JSON files and the Stats files of a primed
cache, every lap's ``_tel.json`` of the 2025 Bahrain race, and, by ``--scenario``, the new files:

- ``today``: none of them (what the data repositories publish now);
- ``published``: the index, a bundle per session and the race's ``tel.v3`` files;
- ``bundle_only`` / ``tel_only``: the index lists one format and only its files are served;
- ``no_index``: the files are served but not the index (the index is published last, or an edge
  still has its old answer);
- ``broken``: the index lists both, but the race's bundle and every second ``tel.v3`` file are
  missing (the readers must fall back to today's files).

Each run is a fresh interpreter on an empty cache. The first wave, the Ergast merge and niquests run
as in production (the child trusts the throwaway certificate through ``wassima``). ``--miss-ms`` is
the delay of a 404 answer (a cold edge of the real CDN takes 180 to 340 ms, a hit 14 ms); the default
is ``--rtt-ms``. ``--index-ms`` delays the answer for ``formats.v1.json`` alone (a late index: does
the telemetry wave start before the reader knows?); ``--connect-ms`` delays each new connection
(26 to 44 ms on the real CDN). Control and candidate alternate; each arm has its tree and its environment
(``--control-env TIF1_SESSION_BUNDLE=true,TIF1_TELEMETRY_COLUMNAR=true``).

Workloads: ``laps`` (``get_session`` + ``laps``), ``load`` (``load()`` + ``results`` + ``t0_date`` +
weather + race control), ``driver_tel`` (laps + all laps of VER), ``all_tel``
(``fetch_all_laps_telemetry()``), ``quali_after_race`` (a ``load`` of the qualifying on the cache
that a ``laps`` run of the race left: the second cold session of a season).

``--verify`` runs each arm once cold and once more on the cache it wrote, and compares the digests
of the frames of both runs between the arms.
``--control-env P7_DUMP=a.pkl --candidate-env P7_DUMP=b.pkl`` also writes the last frame
(pandas); ``paros_frame_columns.py a.pkl b.pkl`` says which columns differ, in type or in value.

Usage (on the sandbox, from the tree)::

    python3 tools/perf/box_run.py --id P7 --get .agents/perf-paros/P7_today.json -- \
      '$PY tools/perf/paros_p7_cold_local.py --cache $R/cache/warm --control-src $R/control/src \
       --candidate-src src --scenario today --workloads laps,load --reps 8 \
       --files-cache $C/out/p7_files.pkl --out .agents/perf-paros/P7_today.json'

The served season is 2025. ``--candidate-env P7_SEASON=index`` makes the candidate ask for its index
(as for the current season), ``P7_SEASON=complete`` lists it in ``COMPLETE_SEASONS``; without it the
candidate behaves as for any finished season that is not listed (today's files, no index request).

Pitfalls: the first run encodes 119 ``tel.v3`` files (about 20 s); ``--files-cache`` keeps them
for the next run (delete it when the encoder changes). The server shares the 4 cores with the
client. The traffic of the first run of each arm is printed: requests and bytes by kind and the
failed ones; ``--log-paths`` lists every request except the lap files. A process that ends
before the index answers stores no answer, so ``quali_after_race`` can show an index request.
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
from urllib.parse import unquote

sys.path.insert(0, str(Path(__file__).resolve().parent))
import corinth_c10_cold_local as c10

YEAR, GP = 2025, "Bahrain Grand Prix"
ROOT = f"{c10.PREFIX}{YEAR}@main/"
RACE = f"{ROOT}{GP}/Race/"
WORKLOADS = ("laps", "load", "driver_tel", "all_tel", "quali_after_race")
SCENARIOS = ("today", "published", "bundle_only", "tel_only", "no_index", "broken")


# -- child -----------------------------------------------------------------------


def _child(workload: str, lib: str, base: str, verify: bool) -> None:
    import atexit

    atexit.register(lambda: print(f"C10_EXIT {time.time()}", file=sys.stderr, flush=True))
    pem = Path(os.environ["C10_CA_PEM"]).read_text(encoding="utf-8")
    import wassima

    wassima.generate_ca_bundle = lambda *_args, **_kwargs: pem  # trust the local CDN only

    out: dict[str, object] = {"t_child": time.time()}
    t_proc = time.perf_counter()

    def step(name, fn):
        t0 = time.perf_counter()
        r = fn()
        out[name] = round((time.perf_counter() - t0) * 1000, 2)
        return r

    import tif1
    from tif1.cdn import CDNSource, get_cdn_manager
    from tif1.core_utils import json_utils

    season = os.environ.get("P7_SEASON")  # the race is of 2025, whose index is not asked for
    if season:
        from tif1 import published_formats

        if season == "index":
            published_formats.FIRST_INDEXED_SEASON = YEAR
        else:
            published_formats.COMPLETE_SEASONS[YEAR] = frozenset(
                {published_formats.SESSION_BUNDLE, published_formats.COLUMNAR_TELEMETRY}
            )
    manager = get_cdn_manager()
    manager.sources = [CDNSource(name="local", base_url=base, priority=1)]
    manager._failure_counts = {"local": 0}
    out["import"] = round((time.perf_counter() - t_proc) * 1000, 2)
    name = "Qualifying" if workload.startswith("quali") else "Race"
    session = step("get_session", lambda: tif1.get_session(YEAR, GP, name, lib=lib))
    frames: list = []
    if workload in ("load", "quali_load"):
        step("load", lambda: session.load())
        frames.append(session.laps)
        frames.append(step("results", lambda: session.results))
        frames.append(step("t0_date", lambda: session.t0_date))
        frames.append(session.weather_data)
        frames.append(session.race_control_messages)
    else:
        frames.append(step("laps", lambda: session.laps))
        if workload == "driver_tel":
            frames.append(step("driver_tel", lambda: session.laps.pick_driver("VER").telemetry))
        elif workload == "all_tel":
            result = step("all_tel", lambda: session.fetch_all_laps_telemetry())
            if verify and isinstance(result, dict):
                frames.extend(result[k] for k in sorted(result))
            elif verify:
                frames.append(result)
    out["in_process_total"] = round((time.perf_counter() - t_proc) * 1000, 2)
    out["native_columnar"] = bool(json_utils.native_columnar_decoder_available())
    out["niquests_imported"] = "niquests" in sys.modules
    if verify:
        out["digest"] = c10._frame_digest(frames)
        if dump := os.environ.get("P7_DUMP"):  # the last frame, plain, for a look at its columns
            import pandas as pd

            pd.DataFrame(frames[-1]).to_pickle(dump)
    print(json.dumps(out))


# -- server ----------------------------------------------------------------------


class LocalCDN(c10.LocalCDN):
    """C10's server with a delay of its own for a 404 and the failed requests counted by kind."""

    async def _handle(self, reader, writer) -> None:
        conn: dict = {}
        self.requests["connections"] += 1
        if self.args.connect_ms:
            await asyncio.sleep(self.args.connect_ms / 1000)  # TCP and TLS set-up of a real edge
        try:
            while True:
                line = await reader.readline()
                if not line:
                    return
                while True:
                    h = await reader.readline()
                    if h in (b"\r\n", b"\n", b""):
                        break
                parts = line.decode("latin-1").split()
                method = parts[0] if parts else "GET"
                target = parts[1] if len(parts) > 1 else "/"
                key = unquote(target.split("?")[0])
                body = self.files.get(key)
                name = key.rsplit("/", 1)[-1]
                if name.endswith("_tel.json"):
                    kind = "lap_json"
                elif name.startswith("tel.v"):
                    kind = "tel_bin"
                elif name.startswith("session.v"):
                    kind = "bundle"
                elif name.startswith("formats.v"):
                    kind = "index"
                else:
                    kind = "json"
                delay = self.args.rtt_ms
                if body is None and self.args.miss_ms is not None:
                    delay = self.args.miss_ms
                if kind == "index" and self.args.index_ms is not None:
                    delay = self.args.index_ms
                await asyncio.sleep(delay / 1000)
                if self.args.log_paths and kind not in ("lap_json", "tel_bin"):
                    status = "404" if body is None else str(len(body))
                    self.log.append(f"{method} {key.removeprefix(c10.PREFIX)} {status}")
                if body is None:
                    self.requests[f"404_{kind}"] += 1
                    self.requests["bytes"] += 9
                    writer.write(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n"
                        b"Content-Type: text/plain\r\n\r\nnot found"
                    )
                    await writer.drain()
                    continue
                head = ["HTTP/1.1 200 OK", f"Content-Length: {len(body)}"]
                if key in self.gz:
                    head.append("Content-Encoding: gzip")
                writer.write(("\r\n".join(head) + "\r\n\r\n").encode())
                if method == "HEAD":
                    self.requests["head"] += 1
                    await writer.drain()
                    continue
                self.requests[kind] += 1
                self.requests["bytes"] += len(body)
                for i in range(0, len(body), 16384):
                    piece = body[i : i + 16384]
                    delay = self.pacer.reserve(len(piece), conn, self.args.conn_mbps * 1e6)
                    if delay > 0:
                        await asyncio.sleep(delay)
                    writer.write(piece)
                    await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError, ssl.SSLError):
            return
        finally:
            writer.close()


def _race_telemetry(cache_dir: str, level: int) -> tuple[dict[str, bytes], dict[str, bytes]]:
    """The race's lap JSON files (gzip) and its ``tel.v3`` files, encoded by this tree."""
    from tif1.cache import _decode_sqlite_value
    from tif1.core_utils.columnar_telemetry import encode_driver_files
    from tif1.core_utils.json_utils import decode_telemetry_payload

    conn = sqlite3.connect(f"file:{Path(cache_dir).as_posix()}/cache.sqlite?mode=ro", uri=True)
    laps: dict[str, bytes] = {}
    by_driver: dict[str, dict[int, bytes]] = defaultdict(dict)
    for gp, driver, lap, data in conn.execute(
        "SELECT gp, driver, lap, data FROM telemetry_cache WHERE year = ? AND session = 'Race'",
        (YEAR,),
    ):
        if unquote(gp) != GP:
            continue
        raw = _decode_sqlite_value(data)
        raw = raw if isinstance(raw, bytes) else raw.encode()
        payload = b'{"tel":' + raw + b"}"
        laps[f"{RACE}{driver}/{lap}_tel.json"] = gzip.compress(payload, 6)
        by_driver[driver][lap] = payload
    conn.close()

    def encode(item):
        driver, payloads = item
        decoded = {lap: decode_telemetry_payload(p)["tel"] for lap, p in payloads.items()}
        return {
            f"{RACE}{driver}/{name}": blob
            for name, blob in encode_driver_files(decoded, level=level).items()
        }

    columnar: dict[str, bytes] = {}
    with ThreadPoolExecutor(3) as pool:
        for encoded in pool.map(encode, by_driver.items()):
            columnar.update(encoded)
    return laps, columnar


def _all_files(args) -> dict[str, dict[str, bytes]]:
    """``{"json", "laps", "bundles", "columnar"}``: path -> body as served (JSON gzipped)."""
    keep = Path(args.files_cache) if args.files_cache else None
    if keep is not None and keep.exists():
        return pickle.loads(keep.read_bytes())
    small = {path: gzip.compress(body, 6) for path, body in c10._cache_files(args.cache).items()}
    laps, columnar = _race_telemetry(args.cache, args.level)
    files = {
        "json": small,
        "laps": laps,
        "bundles": c10._bundle_files([args.cache]),
        "columnar": columnar,
    }
    if keep is not None:
        keep.parent.mkdir(parents=True, exist_ok=True)
        keep.write_bytes(pickle.dumps(files))
    return files


def _published(parts: dict[str, dict[str, bytes]], scenario: str) -> tuple[dict[str, bytes], set]:
    """The files the CDN serves in ``scenario`` and the gzipped ones among them."""
    from tif1.published_formats import (
        COLUMNAR_TELEMETRY,
        INDEX_FILE,
        SESSION_BUNDLE,
        encode_index,
    )

    files = {**parts["json"], **parts["laps"]}
    gz = set(files)
    bundles = dict(parts["bundles"])
    columnar = dict(parts["columnar"])
    if scenario in ("today", "tel_only"):
        bundles = {}
    if scenario in ("today", "bundle_only"):
        columnar = {}
    listed: dict[str, set[str]] = defaultdict(set)
    for path in bundles:
        if path.startswith(ROOT):
            listed[path.removeprefix(ROOT).rsplit("/", 1)[0]].add(SESSION_BUNDLE)
    if columnar:
        listed[f"{GP}/Race"].add(COLUMNAR_TELEMETRY)
    if scenario == "broken":
        bundles.pop(f"{RACE}session.v1.bin", None)
        columnar = {path: columnar[path] for path in sorted(columnar)[::2]}
    files.update(bundles)
    files.update(columnar)
    if scenario not in ("today", "no_index"):
        index = f"{ROOT}{INDEX_FILE}"
        files[index] = gzip.compress(encode_index(listed), 6)
        gz.add(index)
    return files, gz


# -- parent ----------------------------------------------------------------------


def _run_child(workload, lib, src_dir, base, verify, ca_pem, extra_env, keep=None) -> dict:
    cache_dir = keep or tempfile.mkdtemp(prefix="tif1-p7-cold-")
    env = dict(
        os.environ,
        TIF1_CACHE_DIR=cache_dir,
        TIF1_CDN_HEDGE="false",
        C10_CA_PEM=str(ca_pem),
        PYTHONPATH=str(Path(src_dir).resolve()),
        **extra_env,
    )
    for name in ("TIF1_OFFLINE_MODE", "TIF1_SESSION_BUNDLE", "TIF1_TELEMETRY_COLUMNAR"):
        if name not in extra_env:
            env.pop(name, None)
    cmd = [sys.executable, str(Path(__file__).resolve()), "--child", workload]
    cmd += ["--lib", lib, "--base", base] + (["--verify"] if verify else [])
    t_launch = time.time()
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, capture_output=True, text=True, env=env, check=False)
    wall = (time.perf_counter() - t0) * 1000
    if keep is None:
        shutil.rmtree(cache_dir, ignore_errors=True)
    if proc.returncode != 0:
        raise RuntimeError(f"{workload} failed: {proc.stderr[-3000:]}")
    rec = json.loads(proc.stdout.strip().splitlines()[-1])
    rec["process_wall"] = round(wall, 2)
    t_child = rec.pop("t_child")
    rec["startup"] = round((t_child - t_launch) * 1000, 2)
    exits = [line for line in proc.stderr.splitlines() if line.startswith("C10_EXIT ")]
    if exits:
        t_exit = float(exits[-1].split()[1])
        rec["exit_hooks"] = round((t_exit - t_child) * 1000 - rec["in_process_total"], 2)
    return rec


def _one(server, workload, lib, src, base, verify, cert, extra) -> tuple[list[dict], dict, list]:
    """One measured run of an arm (two in ``--verify``: cold, then on its cache)."""
    keep = None
    if verify or workload == "quali_after_race":
        keep = tempfile.mkdtemp(prefix="tif1-p7-kept-")
    try:
        if workload == "quali_after_race":
            _run_child("laps", lib, src, base, False, cert, extra, keep)
            workload = "quali_load"
        server.requests.clear()
        server.log.clear()
        recs = [_run_child(workload, lib, src, base, verify, cert, extra, keep)]
        traffic, log = dict(server.requests), list(server.log)
        if verify:
            recs.append(_run_child(workload, lib, src, base, verify, cert, extra, keep))
            traffic["second_run"] = dict(server.requests)
            for key, value in traffic.items():
                if key != "second_run":
                    traffic["second_run"][key] = traffic["second_run"].get(key, 0) - value
        return recs, traffic, log
    finally:
        if keep is not None:
            shutil.rmtree(keep, ignore_errors=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--child", default=None)
    parser.add_argument("--base", default="")
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--lib", default="pandas", choices=["pandas", "polars"])
    parser.add_argument("--reps", type=int, default=8)
    parser.add_argument("--cache", required=False)
    parser.add_argument("--control-src", required=False)
    parser.add_argument("--candidate-src", required=False)
    parser.add_argument("--control-env", default="")
    parser.add_argument("--candidate-env", default="")
    parser.add_argument("--scenario", default="today", choices=SCENARIOS)
    parser.add_argument("--workloads", default="laps,load")
    parser.add_argument("--level", type=int, default=19, help="zstd level of the tel.v3 files")
    parser.add_argument("--files-cache", default=None, help="keep the encoded files in this file")
    parser.add_argument("--link-mbps", type=float, default=8.0, help="link MB/s")
    parser.add_argument("--conn-mbps", type=float, default=6.0, help="per-connection MB/s")
    parser.add_argument("--rtt-ms", type=float, default=30.0, help="first-byte delay")
    parser.add_argument("--miss-ms", type=float, default=None, help="delay of a 404 answer")
    parser.add_argument("--index-ms", type=float, default=None, help="delay of the index answer")
    parser.add_argument("--connect-ms", type=float, default=0.0, help="delay of a new connection")
    parser.add_argument("--log-paths", action="store_true", help="print each arm's requests")
    parser.add_argument("--out", default=None)
    args = parser.parse_args()
    if args.child:
        _child(args.child, args.lib, args.base, args.verify)
        return

    def env_of(text: str) -> dict[str, str]:
        return dict(item.split("=", 1) for item in text.split(",") if item)

    # This tree's codecs build the files (the A/A arm may run two control trees).
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
    t0 = time.perf_counter()
    parts = _all_files(args)
    files, gz = _published(parts, args.scenario)
    sizes = {name: f"{len(part)} files, {sum(map(len, part.values())) / 1e3:.0f} KB"
             for name, part in parts.items()}  # fmt: skip
    print(f"{sizes}", flush=True)
    workdir = Path(tempfile.mkdtemp(prefix="tif1-p7-tls-"))
    cert, key = c10._tls_files(workdir)
    tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    tls.load_cert_chain(cert, key)
    tls.set_alpn_protocols(["http/1.1"])
    server = LocalCDN(files, gz, args, tls)
    server.start()
    base = f"https://127.0.0.1:{server.port}/gh/TracingInsights"
    print(
        f"scenario {args.scenario}: serving {len(files)} files ({time.perf_counter() - t0:.1f}s)",
        flush=True,
    )

    summary: dict[str, dict] = {}
    arms_env = {"control": env_of(args.control_env), "candidate": env_of(args.candidate_env)}
    arms_src = {"control": args.control_src, "candidate": args.candidate_src}
    for workload in args.workloads.split(","):
        arms: dict[str, list[dict]] = {"control": [], "candidate": []}
        second: dict[str, dict] = {}
        traffic: dict[str, dict] = {}
        reps = 1 if args.verify else args.reps
        for i in range(reps):
            order = ("control", "candidate") if i % 2 == 0 else ("candidate", "control")
            for arm in order:
                recs, sent, log = _one(
                    server, workload, args.lib, arms_src[arm], base, args.verify, cert,
                    arms_env[arm],
                )  # fmt: skip
                arms[arm].append(recs[0])
                if len(recs) > 1:
                    second[arm] = recs[1]
                if i == 0:
                    traffic[arm] = sent
                    if args.log_paths:
                        print(f"--- {workload} {arm}:\n  " + "\n  ".join(log), flush=True)
        ctl, cand = arms["control"], arms["candidate"]
        wins = sum(b["process_wall"] < a["process_wall"] for a, b in zip(ctl, cand, strict=True))
        summary[workload] = {
            "control": c10._summarize(ctl),
            "candidate": c10._summarize(cand),
            "candidate_faster_pairs": f"{wins}/{reps}",
            "traffic_control": traffic["control"],
            "traffic_candidate": traffic["candidate"],
            "native_columnar": cand[0].get("native_columnar"),
            "niquests_imported": [
                ctl[0].get("niquests_imported"),
                cand[0].get("niquests_imported"),
            ],
            "runs_control": ctl,
            "runs_candidate": cand,
        }
        line = ""
        if args.verify:
            cold = ctl[0].get("digest") == cand[0].get("digest")
            warm = second["control"].get("digest") == second["candidate"].get("digest")
            same = ctl[0].get("digest") == second["control"].get("digest")
            summary[workload].update(digest_equal_cold=cold, digest_equal_second=warm)
            summary[workload]["digest_second_equals_cold"] = same
            line = f"  digests equal: cold {cold}, second run {warm}, second == cold {same}"
        c = summary[workload]["control"]["process_wall"]
        d = summary[workload]["candidate"]["process_wall"]
        print(
            f"[{args.lib}] {args.scenario} {workload:16s} control {c['median']:.0f}/{c['min']:.0f}"
            f"  candidate {d['median']:.0f}/{d['min']:.0f}  faster {wins}/{reps}{line}\n"
            f"    traffic control   {traffic['control']}\n"
            f"    traffic candidate {traffic['candidate']}",
            flush=True,
        )
        for phase in ("get_session", "laps", "load", "results", "t0_date", "driver_tel", "all_tel"):
            if phase in summary[workload]["control"]:
                a = summary[workload]["control"][phase]["median"]
                b = summary[workload]["candidate"][phase]["median"]
                print(f"    {phase:12s} {a:8.1f} -> {b:8.1f}", flush=True)
    shutil.rmtree(workdir, ignore_errors=True)
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(
            json.dumps({"lib": args.lib, "args": vars(args), "summary": summary}, indent=1) + "\n",
            encoding="utf-8",
        )


if __name__ == "__main__":
    main()

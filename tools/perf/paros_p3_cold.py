"""Paros P3: what a cold columnar wave writes to the cache, and what the next process pays for it.

    python tools/perf/paros_p3_cold.py --cache <primed cache> --files <files.pkl> \
        --arms control=<control src>,candidate=src --lib pandas --reps 4 \
        --warm fastest,lone,all_tel,other_fastest,other_all_tel --out out.json

Serves the 2025 Bahrain race with the local CDN of `corinth_c8_cold_local.py` (`tel.v3` files, the session
files, and the lap JSON for fallbacks). For each arm and repetition, interleaved (ABAB):

- `cold`: a fresh process on an empty cache runs `get_session`, `laps`, `fetch_all_laps_telemetry()`.
  Printed: the steps, `exit` (from the last statement of the script to the end of the process: the wait
  for the cache writers), the process wall, the peak memory and the size of the cache folder.
- each `--warm` workload: a new process, offline, on the cache the cold run wrote, in the order given:
  `fastest` (the fastest lap of every driver after `load()`), `lone` (`get_fastest_lap_tel()`),
  `all_tel` (`fetch_all_laps_telemetry()`), and `other_<workload>` on the other backend. Each prints a
  digest of its frames; the summary says whether the arms agree, and which of numpy, pandas, pyarrow
  and polars the process imported.
  Warm wins count `in_process_total` (the digest is computed after it), cold wins the process wall.

An arm is `name=src`, `name=src:patch` or `name=src:patch:warm src`. Patches measure a ceiling on an
unchanged tree: `nopayload` (no lap payload is written), `noframes` (no frame row is written),
`nopayload+noframes`. The patch `nonative` runs the warm workloads with `TIF1_DISABLE_NATIVE=1` (the numpy
twins decode). A warm src runs the warm workloads on another tree than the cold run: an earlier release
on a cache of this tree, or this tree on a cache of an earlier release.
`--no-files` serves no `tel.v3` file (today's CDN). `--verify` adds the digest of the cold frames (one repetition, timings not valid).

Pitfalls: needs a tif1-native with the `tel_*` kernels. The first run encodes the files with the first
arm's tree and stores them in `--files` (about 80 MB); later runs read that file. `traffic` counts the
requests of the first cold run of each arm: more `json` requests than session files means that laps fell
back to their JSON. The warm workloads change the cache (the other backend writes its frame rows), so
their order matters and is the same for every arm.
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import pickle
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import unquote

sys.path.insert(0, str(Path(__file__).resolve().parent))
import corinth_c8_cold_local as harness

RACE = (harness.YEAR, harness.GP, harness.SESSION)
MODULES = ("numpy", "pandas", "pyarrow", "polars", "niquests")


def _patch(name: str) -> None:
    from tif1.cache import Cache

    if "nopayload" in name:
        Cache._set_telemetry = lambda *_a, **_k: None  # type: ignore[method-assign]
    if "noframes" in name:
        Cache.set_telemetry_frames_batch = lambda *_a, **_k: 0  # type: ignore[method-assign]


def _child(workload: str, lib: str, base: str, verify: bool) -> None:
    import resource

    out: dict[str, object] = {}
    t_proc = time.perf_counter()

    def step(name, fn):
        t0 = time.perf_counter()
        value = fn()
        out[name] = round((time.perf_counter() - t0) * 1000, 2)
        return value

    import tif1

    if os.environ.get("P3_PATCH"):
        _patch(os.environ["P3_PATCH"])
    if workload.startswith("other_"):
        workload = workload[6:]
        lib = "polars" if lib == "pandas" else "pandas"
    frames: list = []
    if workload == "cold":
        from tif1.cdn import CDNSource, get_cdn_manager
        from tif1.core_utils import json_utils

        if not json_utils.native_columnar_decoder_available():
            raise SystemExit("tif1-native has no tel_* kernels: install 0.4.0")
        manager = get_cdn_manager()
        manager.sources = [CDNSource(name="local", base_url=base, priority=1)]
        manager._failure_counts = {"local": 0}
        out["import"] = round((time.perf_counter() - t_proc) * 1000, 2)
        session = step("get_session", lambda: tif1.get_session(*RACE, lib=lib))
        step("laps", lambda: session.laps)
        result = step("all_tel", session.fetch_all_laps_telemetry)
        out["frames"] = len(result)
        if verify:
            frames.extend(result[key] for key in sorted(result))
    else:
        session = step("get_session", lambda: tif1.get_session(*RACE, lib=lib))
        if workload == "lone":
            frames.append(step("lone", session.get_fastest_lap_tel))
        elif workload == "all_tel":
            result = step("all_tel", session.fetch_all_laps_telemetry)
            out["frames"] = len(result)
            frames.extend(result[key] for key in sorted(result))
        elif workload == "fastest":
            step("load", lambda: session.load(weather=False, messages=False))
            laps = session.laps
            drivers = list(dict.fromkeys(laps["Driver"].to_list()))

            def loop():
                for driver in drivers:
                    lap = laps.pick_driver(driver).pick_fastest()
                    if lap is not None:
                        frames.append(lap.telemetry)

            step("fastest", loop)
            out["frames"] = len(frames)
        else:
            raise SystemExit(f"unknown workload {workload}")
    out["in_process_total"] = round((time.perf_counter() - t_proc) * 1000, 2)
    out["modules"] = [name for name in MODULES if name in sys.modules]
    out["peak_mb"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)
    if frames:
        out["digest"] = harness._frame_digest(frames)[:16]
    sys.stdout.flush()
    out["t_end"] = time.time()
    print(json.dumps(out), flush=True)


def _encode(cache_dir: str, out_path: str) -> None:
    """Child: the race's files for the local CDN, encoded by the tree on PYTHONPATH."""
    from tif1.cache import _decode_sqlite_value
    from tif1.core_utils.columnar_telemetry import encode_driver_files
    from tif1.core_utils.json_utils import decode_telemetry_payload

    year, gp, session = RACE
    conn = sqlite3.connect(f"file:{Path(cache_dir) / 'cache.sqlite'}?mode=ro", uri=True)
    files: dict[str, bytes] = {}
    gz: set[str] = set()
    for key, data in conn.execute("SELECT key, data FROM cache WHERE key LIKE ?", (f"{year}/%",)):
        rest = unquote(key.partition("/")[2])
        if not rest.startswith(f"{gp}/{session}/"):
            continue
        raw = _decode_sqlite_value(data)
        path = f"{harness.PREFIX}{year}@main/{rest}"
        files[path] = gzip.compress(raw if isinstance(raw, bytes) else raw.encode(), 6)
        gz.add(path)
    by_driver: dict[str, dict[int, bytes]] = {}
    for stored_gp, driver, lap, data in conn.execute(
        "SELECT gp, driver, lap, data FROM telemetry_cache WHERE year = ? AND session = ?",
        (year, session),
    ):
        if unquote(stored_gp) != gp:
            continue
        raw = _decode_sqlite_value(data)
        payload = b'{"tel":' + (raw if isinstance(raw, bytes) else raw.encode()) + b"}"
        path = f"{harness.PREFIX}{year}@main/{gp}/{session}/{driver}/{lap}_tel.json"
        files[path] = gzip.compress(payload, 1)
        gz.add(path)
        by_driver.setdefault(driver, {})[lap] = payload
    for driver, laps in by_driver.items():
        decoded = {lap: decode_telemetry_payload(p)["tel"] for lap, p in laps.items()}
        for name, blob in encode_driver_files(decoded, level=19).items():
            files[f"{harness.PREFIX}{year}@main/{gp}/{session}/{driver}/{name}"] = blob
    Path(out_path).write_bytes(pickle.dumps((files, gz)))


def _run(workload: str, args, src: str, patch: str, base: str, cache_dir: str) -> dict:
    env = dict(
        os.environ,
        TIF1_CACHE_DIR=cache_dir,
        TIF1_CDN_FIRST_WAVE="false",
        TIF1_CDN_HEDGE="false",
        TIF1_ERGAST_RESULTS="false",
        TIF1_TELEMETRY_COLUMNAR="true",
        PYTHONPATH=str(Path(src).resolve()),
        P3_PATCH=patch,
    )
    if workload == "cold":
        env.pop("TIF1_OFFLINE_MODE", None)
    else:
        env["TIF1_OFFLINE_MODE"] = "true"
        if "nonative" in patch:
            env["TIF1_DISABLE_NATIVE"] = "1"
    cmd = [sys.executable, str(Path(__file__).resolve()), "--child", workload, "--lib", args.lib]
    cmd += ["--base", base] + (["--verify"] if args.verify else [])
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, capture_output=True, text=True, env=env, check=False)
    ended = time.time()
    wall = (time.perf_counter() - t0) * 1000
    if proc.returncode != 0:
        raise RuntimeError(f"{workload} ({src}, {patch}) failed: {proc.stderr[-3000:]}")
    rec = json.loads(proc.stdout.strip().splitlines()[-1])
    rec["exit"] = round((ended - rec.pop("t_end")) * 1000, 1)
    rec["process_wall"] = round(wall, 1)
    if proc.stderr.strip():
        rec["stderr"] = proc.stderr.strip()[-600:]
    return rec


def _tables(cache_dir: str) -> dict[str, str]:
    conn = sqlite3.connect(f"file:{Path(cache_dir) / 'cache.sqlite'}?mode=ro", uri=True)
    out = {}
    for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall():
        columns = [row[1] for row in conn.execute(f"PRAGMA table_info({name})")]
        rows, size = conn.execute(
            f"SELECT count(*), sum(length({columns[-1]})) FROM {name}"
        ).fetchone()
        if rows:
            out[name] = f"{rows} rows, {(size or 0) / 1e6:.1f} MB"
    return out


def _median(recs: list[dict], key: str) -> float | None:
    values = [r[key] for r in recs if isinstance(r.get(key), int | float)]
    return round(statistics.median(values), 1) if values else None


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--child")
    parser.add_argument("--base", default="")
    parser.add_argument("--cache")
    parser.add_argument("--files", help="pickle of the served files (written when missing)")
    parser.add_argument("--arms", default="control=src")
    parser.add_argument("--lib", default="pandas", choices=["pandas", "polars"])
    parser.add_argument("--reps", type=int, default=4)
    parser.add_argument("--warm", default="")
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--no-files", action="store_true", help="serve no tel.v3 files (404)")
    parser.add_argument("--link-mbps", type=float, default=100.0)
    parser.add_argument("--conn-mbps", type=float, default=50.0)
    parser.add_argument("--rtt-ms", type=float, default=30.0)
    parser.add_argument("--out")
    args = parser.parse_args()
    if args.child == "encode":
        _encode(args.cache, args.files)
        return
    if args.child:
        _child(args.child, args.lib, args.base, args.verify)
        return

    arms: dict[str, tuple[str, str, str]] = {}
    for spec in args.arms.split(","):
        name, _, rest = spec.partition("=")
        src, patch, warm_src = [*rest.split(":"), "", ""][:3]
        arms[name] = (src, patch, warm_src or src)
    if not args.files or not Path(args.files).exists():
        target = args.files or str(Path(tempfile.mkdtemp(prefix="p3-files-")) / "files.pkl")
        Path(target).parent.mkdir(parents=True, exist_ok=True)
        first_src = next(iter(arms.values()))[0]
        env = dict(os.environ, PYTHONPATH=str(Path(first_src).resolve()))
        cmd = [sys.executable, __file__, "--child", "encode", "--cache", args.cache]
        subprocess.run([*cmd, "--files", target], env=env, check=True)
        args.files = target
    files, gz = pickle.loads(Path(args.files).read_bytes())
    if args.no_files:  # today's CDN: the laps come from their JSON
        files = {path: body for path, body in files.items() if "/tel.v3." not in path}
    args.log_paths = False
    server = harness.LocalCDN(files, gz, args)
    server.start()
    base = f"http://127.0.0.1:{server.port}/gh/TracingInsights"
    columnar = [p for p in files if "/tel.v3." in p]
    print(
        f"{len(columnar)} columnar files, {sum(len(files[p]) for p in columnar) / 1e6:.2f} MB; "
        f"link {args.link_mbps:g}/{args.conn_mbps:g} MB/s, {args.rtt_ms:g} ms",
        flush=True,
    )

    warm = [w for w in args.warm.split(",") if w]
    reps = 1 if args.verify else args.reps
    runs: dict[str, dict[str, list[dict]]] = {a: {w: [] for w in ["cold", *warm]} for a in arms}
    extra: dict[str, dict] = {a: {} for a in arms}
    names = list(arms)
    for rep in range(reps):
        for name in names[rep % len(names) :] + names[: rep % len(names)]:
            src, patch, warm_src = arms[name]
            cache_dir = tempfile.mkdtemp(prefix="p3-cold-")
            try:
                server.requests.clear()
                rec = _run("cold", args, src, patch, base, cache_dir)
                rec["cache_mb"] = round(
                    sum(p.stat().st_size for p in Path(cache_dir).glob("*")) / 1e6, 1
                )
                runs[name]["cold"].append(rec)
                if rep == 0:
                    extra[name] = {"traffic": dict(server.requests), "tables": _tables(cache_dir)}
                for workload in warm:
                    rec = _run(workload, args, warm_src, patch, base, cache_dir)
                    runs[name][workload].append(rec)
            finally:
                shutil.rmtree(cache_dir, ignore_errors=True)

    summary: dict[str, dict] = {}
    first = names[0]
    for workload in ["cold", *warm]:
        keys = [k for k, v in runs[first][workload][0].items() if isinstance(v, int | float)]
        print(f"\n[{args.lib}] {workload}: medians of {reps}")
        summary[workload] = {}
        for name in names:
            recs = runs[name][workload]
            medians = {key: _median(recs, key) for key in keys}
            digests = sorted({r.get("digest", "-") for r in recs})
            modules = sorted({",".join(r["modules"]) for r in recs})
            # Warm processes hash their frames after the work: compare the work.
            key = "process_wall" if workload == "cold" else "in_process_total"
            won = sum(b[key] < a[key] for a, b in zip(runs[first][workload], recs, strict=True))
            wins = "" if name == first else f"  wins vs {first} ({key}): {won}/{reps}"
            summary[workload][name] = {
                "medians": medians,
                "digests": digests,
                "modules": modules,
                "wins": wins.strip(),
                "runs": recs,
            }
            print(f"  {name:10s} " + "  ".join(f"{k} {v}" for k, v in medians.items()) + wins)
            print(f"  {'':10s} digest {digests}  modules {modules}")
            errors = {r["stderr"] for r in recs if r.get("stderr")}
            for text in list(errors)[:2]:
                print(f"  {'':10s} stderr: {text[-300:]}")
        agree = len({tuple(summary[workload][n]["digests"]) for n in names}) == 1
        print(f"  digests agree: {agree}")
        summary[workload]["digests_agree"] = agree
    for name in names:
        print(f"\n{name}: traffic {extra[name].get('traffic')}")
        for table, text in extra[name].get("tables", {}).items():
            print(f"  {table}: {text}")
    if args.out:
        Path(args.out).write_text(
            json.dumps({"args": vars(args), "summary": summary, "extra": extra}, indent=1) + "\n",
            encoding="utf-8",
        )


if __name__ == "__main__":
    main()

"""Cold runs on the real CDNs: the JSON files against the published `tel.v3` and `session.v1` files.

    python tools/perf/paros_real_cdn.py --year 2025 --gp "Bahrain Grand Prix" --session Race \\
        --workloads fastest,driver,all --arms old,new,hf --reps 3 --out real.json

Every run is a fresh process on an empty cache, the arms take turns. `old` never asks for the new files.
`new` reads them as a release does that names the season in `COMPLETE_SEASONS`. `hf` is `new` with
Hugging Face as the only CDN: what a reader gets for a file that jsDelivr refuses. The first round is
not timed: it fills the edge caches and compares the values of the arms (`same values`).

`--driver` is the driver of the `driver` workload.

Pitfalls: needs `tif1-native` 0.4.0 or later, else the new files are never asked for (the run stops).
The numbers include the network of the day: compare arms of one run only. `all` downloads the whole
session once per run and arm. On the sandbox start the command with `unset TIF1_CACHE_DIR
TIF1_OFFLINE_MODE` (this script does it for its children as well).
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HF = "https://huggingface.co/buckets/tracinginsights"


def _child(args: argparse.Namespace) -> None:
    started = time.perf_counter()
    import tif1
    from tif1 import published_formats
    from tif1.core_utils import json_utils

    if args.child != "old":
        if not json_utils.native_columnar_decoder_available():
            raise SystemExit("tif1-native cannot read the new files")
        published_formats.COMPLETE_SEASONS[args.year] = frozenset(
            {published_formats.SESSION_BUNDLE, published_formats.COLUMNAR_TELEMETRY}
        )
    session = tif1.get_session(args.year, args.gp, args.session, lib=args.lib)
    session.load()
    laps = session.laps
    loaded = time.perf_counter()
    if args.workloads == "fastest":
        frames = [laps.pick_fastest().get_telemetry()]
    elif args.workloads == "driver":
        frames = [laps.pick_drivers(args.driver).telemetry]
    else:
        every = session.fetch_all_laps_telemetry()  # (driver, lap) -> frame
        frames = [every[key] for key in sorted(every)]
    done = time.perf_counter()
    out = {
        "load": loaded - started,
        "telemetry": done - loaded,
        "total": done - started,
        "rows": sum(len(frame) for frame in frames),
    }
    if args.digest:
        import hashlib

        import pandas as pd

        digest = hashlib.sha256()
        for frame in [*frames, laps, session.results, session.weather_data]:
            plain = frame.to_pandas() if hasattr(frame, "to_pandas") else frame
            digest.update(repr([(c, str(t)) for c, t in plain.dtypes.items()]).encode())
            digest.update(pd.util.hash_pandas_object(pd.DataFrame(plain)).to_numpy().tobytes())
        out["digest"] = digest.hexdigest()
    print(json.dumps(out))


def _run(args: argparse.Namespace, workload: str, arm: str, *, digest: bool) -> dict:
    env = {k: v for k, v in os.environ.items() if not k.startswith("TIF1_")}
    if arm == "old":
        env.update(TIF1_TELEMETRY_COLUMNAR="false", TIF1_SESSION_BUNDLE="false")
    if arm == "hf":
        env["TIF1_CDNS"] = HF
    command = [sys.executable, __file__, "--child", arm, "--workloads", workload]
    command += ["--year", str(args.year), "--gp", args.gp, "--session", args.session]
    command += ["--driver", args.driver, "--lib", args.lib, *(["--digest"] if digest else [])]
    with tempfile.TemporaryDirectory(prefix="tif1-real-cdn-") as cache:
        env.update(TIF1_CACHE_DIR=cache, HOME=cache)
        started = time.perf_counter()
        run = subprocess.run(command, env=env, capture_output=True, text=True, check=False)
        wall = time.perf_counter() - started
        size = sum(p.stat().st_size for p in Path(cache).rglob("*") if p.is_file())
    if run.returncode:
        raise SystemExit(f"{arm} {workload} failed:\n{run.stderr[-3000:]}")
    warnings = [line for line in run.stderr.splitlines() if line.strip()]
    result = json.loads(run.stdout.splitlines()[-1])
    return {**result, "process": wall, "cache_mb": size / 1e6, "stderr": warnings[-5:]}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--gp", default="Bahrain Grand Prix")
    parser.add_argument("--session", default="Race")
    parser.add_argument("--driver", default="VER")
    parser.add_argument("--lib", default="pandas", choices=["pandas", "polars"])
    parser.add_argument("--workloads", default="fastest,driver,all")
    parser.add_argument("--arms", default="old,new,hf")
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--out", default=None)
    parser.add_argument("--child", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--digest", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.child:
        _child(args)
        return
    arms = args.arms.split(",")
    summary = {}
    for workload in args.workloads.split(","):
        first = {arm: _run(args, workload, arm, digest=True) for arm in arms}
        same = len({run["digest"] for run in first.values()}) == 1
        rows = {arm: run["rows"] for arm, run in first.items()}
        print(f"[{args.lib}] {args.gp} {args.session} {workload}: same values {same}, rows {rows}")
        for arm, run in first.items():
            for line in run["stderr"]:
                print(f"  {arm} stderr: {line[:200]}")
        runs: dict[str, list[dict]] = {arm: [] for arm in arms}
        for rep in range(args.reps):
            for arm in arms if rep % 2 == 0 else reversed(arms):
                runs[arm].append(_run(args, workload, arm, digest=False))
        for arm in arms:
            line = f"  {arm:4s}"
            for key in ("process", "load", "telemetry"):
                values = [run[key] for run in runs[arm]]
                line += f"  {key} {statistics.median(values):.2f} s (best {min(values):.2f})"
            print(f"{line}  cache {runs[arm][0]['cache_mb']:.1f} MB", flush=True)
        summary[workload] = {"same_values": same, "first": first, "runs": runs}
    if args.out:
        Path(args.out).write_text(json.dumps(summary, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()

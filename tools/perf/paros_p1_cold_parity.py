"""Paros P1: do two trees give the same pandas telemetry on a cold run and on the cache it wrote?

    python tools/perf/paros_p1_cold_parity.py --cache $R/cache/warm --control-src $R/control/src \\
        --candidate-src src --work $C/out/parity

Serves the 2025 Bahrain race with the local CDN of `corinth_c8_cold_local.py` (`tel.v3` files and
lap JSON). For each workload, each tree runs once in a fresh process on an empty cache (`cold`),
then both trees read each cache offline in fresh processes (`warm`: the control reads the cache the
candidate wrote, and the other way round). Every run prints the fingerprint of
`paros_p1_frames.py` over its frames, in the order the call returned them.

Workloads:

- `all`: `fetch_all_laps_telemetry()`;
- `eager`: `load(telemetry="eager")`, then `fetch_all_laps_telemetry()`;
- `wave`: `load(telemetry="lazy")`, then a driver's `laps.telemetry` (one wave) and the lap frames
  that the wave left in the session;
- `json`: `all` with the columnar reader off (today's CDN: lap JSON only).

It passes when the two trees agree on every cold run and on every warm read. The order of the
frames is part of the cold check; on warm reads it is printed apart, because a warm
`fetch_all_laps_telemetry()` returns its frames in a different order from run to run in the
control too. Cold and warm fingerprints of one tree are printed too; they differ in the control.

Pitfalls: a cold cache is about 140 MB, and two exist at a time: keep `--work` on a disk with 400 MB
free; the folder is emptied after each workload. Needs a tif1-native with the `tel_*` kernels.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import corinth_c8_cold_local as harness
import paros_p1_frames as frames_probe

WORKLOADS = ("all", "eager", "wave", "json")
WAVE_DRIVER = "VER"


def _merged_digest(frame) -> str:
    import pandas as pd

    digest = hashlib.sha256()
    digest.update(repr((type(frame).__name__, frame.columns.tolist())).encode())
    digest.update(repr([str(d) for d in frame.dtypes]).encode())
    digest.update(pd.util.hash_pandas_object(frame, index=True).to_numpy().tobytes())
    return digest.hexdigest()


def _child(workload: str, base: str) -> None:
    import tif1
    from tif1.core_utils import json_utils

    if base:
        from tif1.cdn import CDNSource, get_cdn_manager

        if not json_utils.native_columnar_decoder_available():
            raise SystemExit("tif1-native has no tel_* kernels: install 0.4.0")
        manager = get_cdn_manager()
        manager.sources = [CDNSource(name="local", base_url=base, priority=1)]
        manager._failure_counts = {"local": 0}
    session = tif1.get_session(harness.YEAR, harness.GP, harness.SESSION, lib="pandas")
    out: dict[str, object] = {}
    if workload == "wave":
        session.load(telemetry="lazy", weather=False, messages=False)
        laps = session.laps.pick_driver(WAVE_DRIVER)
        out["merged"] = _merged_digest(laps.telemetry)
        refs = [ref for ref in session._telemetry_lap_refs(session.laps) if ref[0] == WAVE_DRIVER]
        frames = {ref: session._memo.get("telemetry_df", ref) for ref in refs}
        frames = {ref: frame for ref, frame in frames.items() if frame is not None}
    else:
        if workload == "eager":
            session.load(telemetry="eager", weather=False, messages=False)
        else:
            _ = session.laps
        frames = session.fetch_all_laps_telemetry()
    out["frames"] = len(frames)
    out["order"] = hashlib.sha256(repr(list(frames)).encode()).hexdigest()
    out["digest"], out["rows_digest"], _bytes = frames_probe._fingerprint(session, frames)
    print(json.dumps(out))


def _run(src: str, workload: str, cache_dir: Path, base: str) -> dict:
    env = dict(
        os.environ,
        TIF1_CACHE_DIR=str(cache_dir),
        TIF1_CDN_FIRST_WAVE="false",
        TIF1_CDN_HEDGE="false",
        TIF1_ERGAST_RESULTS="false",
        TIF1_TELEMETRY_COLUMNAR="false" if workload == "json" else "true",
        PYTHONPATH=str(Path(src).resolve()),
    )
    if base:
        env.pop("TIF1_OFFLINE_MODE", None)
    else:
        env["TIF1_OFFLINE_MODE"] = "true"
    command = [sys.executable, __file__, "--child", workload, "--base", base]
    done = subprocess.run(command, env=env, capture_output=True, text=True, check=False)
    if done.returncode != 0:
        raise SystemExit(f"{workload} on {src} failed: {done.stderr[-3000:]}")
    return json.loads(done.stdout.strip().splitlines()[-1])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache")
    parser.add_argument("--control-src")
    parser.add_argument("--candidate-src", default="src")
    parser.add_argument("--work", help="folder for the cold caches (emptied)")
    parser.add_argument("--workloads", default=",".join(WORKLOADS))
    parser.add_argument("--link-mbps", type=float, default=100.0)
    parser.add_argument("--conn-mbps", type=float, default=50.0)
    parser.add_argument("--rtt-ms", type=float, default=5.0)
    parser.add_argument("--out")
    parser.add_argument("--child")
    parser.add_argument("--base", default="")
    args = parser.parse_args()
    if args.child:
        _child(args.child, args.base)
        return
    args.log_paths = False
    sys.path.insert(0, str(Path(args.candidate_src).resolve()))
    files, gz = harness._load_files(args.cache, False, 3)
    files.update(harness._tree_files(sys.executable, args.candidate_src, args.cache, 3))
    server = harness.LocalCDN(files, gz, args)
    server.start()
    base = f"http://127.0.0.1:{server.port}/gh/TracingInsights"
    trees = {"control": args.control_src, "candidate": args.candidate_src}
    work = Path(args.work)
    report: dict[str, object] = {}
    passed = True
    for workload in args.workloads.split(","):
        shutil.rmtree(work, ignore_errors=True)
        runs: dict[str, dict] = {}
        for tree, src in trees.items():
            server.requests.clear()
            runs[f"cold {tree}"] = _run(src, workload, work / tree, base)
            runs[f"cold {tree}"]["traffic"] = dict(server.requests)
        for wrote in trees:
            for reads, src in trees.items():
                name = f"warm {reads} on the cache of {wrote}"
                runs[name] = _run(src, workload, work / wrote, "")
        shutil.rmtree(work, ignore_errors=True)
        keys = [key for key in runs["cold control"] if key != "traffic"]
        cold = all(runs["cold control"][k] == runs["cold candidate"][k] for k in keys)
        warm_runs = [run for name, run in runs.items() if name.startswith("warm")]
        # The order of a warm `fetch_all_laps_telemetry()` changes from run to run in the
        # control too (frame-tier rows come back as the pooled reads finish): reported apart.
        values = [k for k in keys if k != "order"]
        warm = all(run[k] == warm_runs[0][k] for run in warm_runs for k in values)
        warm_order = all(run["order"] == warm_runs[0]["order"] for run in warm_runs)
        same = all(runs["cold control"][k] == warm_runs[0][k] for k in values)
        traffic = runs["cold control"]["traffic"] == runs["cold candidate"]["traffic"]
        passed = passed and cold and warm
        report[workload] = {
            "cold_equal": cold,
            "warm_equal": warm,
            "warm_order_equal": warm_order,
            "cold_equals_warm": same,
            "same_requests": traffic,
            "frames": runs["cold candidate"]["frames"],
            "runs": runs,
        }
        print(
            f"{workload}: frames {runs['cold candidate']['frames']}, cold equal {cold}, "
            f"warm equal (4 reads) {warm}, warm order equal {warm_order}, "
            f"cold equals warm {same}, same requests {traffic}, "
            f"traffic {runs['cold candidate']['traffic']}",
            flush=True,
        )
    if args.out:
        Path(args.out).write_text(json.dumps(report, indent=1) + "\n", encoding="utf-8")
    print("PASS" if passed else "FAIL", flush=True)
    raise SystemExit(0 if passed else 1)


if __name__ == "__main__":
    main()

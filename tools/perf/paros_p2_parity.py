"""Paros P2 parity: a cold run and the next warm process, control against candidate.

    python tools/perf/box_run.py --id P2 --check -- '$PY tools/perf/paros_p2_parity.py --cache $R/cache/warm \
        --control-src $R/control/src --candidate-src src --lib polars --out $C/out/parity_polars.json'

Serves 2025 Bahrain (race) with the local CDN of `corinth_c8_cold_local.py` (`tel.v3` files encoded by the
candidate tree, both arms read the same files). `--scenario` chooses what the CDN serves:

- `good`: every file;
- `damaged`: one file cut in half, and one re-encoded without its first lap (that lap comes from its JSON);
- `missing`: one file deleted (its 404 marks the session as having no files: the laps still queued read JSON);
- `nofiles`: no `tel.v3` file at all (today's CDN).

For each workload and each tree:

- `cold`: a new process on an empty cache runs the workload and prints the digest of its frames;
- `warm`: a second process, offline, runs it again on the cache the first one wrote;
- `cross` (candidate only): the control tree reads the cache that the candidate wrote.

It fails (exit 1) unless cold, warm and cross digests of the candidate equal the control's. It also prints the
peak memory (`ru_maxrss`) of each process.

Pitfalls: the digest of polars frames goes through `to_list()`, which rounds times to microseconds; the unit
tests compare nanoseconds. The warm process is offline, so a lap the cold run did not store shows as a missing
frame in both arms alike. One process at a time: fine under `--check`. Not a timing: use
`corinth_c8_cold_local.py` for that.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import corinth_c8_cold_local as harness

_WRAPPER = (
    "import atexit, resource, runpy, sys\n"
    "atexit.register(lambda: sys.stderr.write("
    "'maxrss_kb=%d\\n' % resource.getrusage(resource.RUSAGE_SELF).ru_maxrss))\n"
    "sys.argv = sys.argv[1:]\n"
    "runpy.run_path(sys.argv[0], run_name='__main__')\n"
)


def _run(workload: str, lib: str, src: str, base: str, cache_dir: str, *, offline: bool) -> dict:
    env = dict(
        os.environ,
        TIF1_CACHE_DIR=cache_dir,
        TIF1_CDN_FIRST_WAVE="false",
        TIF1_CDN_HEDGE="false",
        TIF1_ERGAST_RESULTS="false",
        TIF1_TELEMETRY_COLUMNAR="true",
        PYTHONPATH=str(Path(src).resolve()),
    )
    env.pop("TIF1_OFFLINE_MODE", None)
    if offline:
        env["TIF1_OFFLINE_MODE"] = "true"
    cmd = [sys.executable, "-c", _WRAPPER, str(Path(harness.__file__).resolve())]
    cmd += ["--child", workload, "--lib", lib, "--base", base, "--verify"]
    proc = subprocess.run(cmd, capture_output=True, text=True, env=env, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"{workload} failed: {proc.stderr[-3000:]}")
    record = json.loads(proc.stdout.strip().splitlines()[-1])
    for line in proc.stderr.splitlines():
        if line.startswith("maxrss_kb="):
            record["maxrss_mb"] = round(int(line.split("=")[1]) / 1024, 1)
    return record


def _damage(files: dict[str, bytes], scenario: str) -> None:
    """Edit the served `tel.v3` files of the race for `scenario` (prints what changed)."""
    if scenario not in ("damaged", "missing"):
        return
    race = f"{harness.PREFIX}{harness.YEAR}@main/{harness.GP}/{harness.SESSION}/"
    paths = sorted(p for p in files if p.startswith(race) and "/tel.v3." in p)
    if scenario == "missing":
        del files[paths[5]]
        print(f"deleted {paths[5]}", flush=True)
        return
    cut = paths[3]
    files[cut] = files[cut][: len(files[cut]) // 2]
    from tif1.core_utils.columnar_telemetry import decode_driver_file, encode_driver_file

    short = paths[len(paths) // 2]
    laps = decode_driver_file(files[short])
    dropped = min(laps)
    del laps[dropped]
    files[short] = encode_driver_file(laps, level=19)
    print(f"cut {cut}; re-encoded {short} without lap {dropped}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache", required=True)
    parser.add_argument("--control-src", required=True)
    parser.add_argument("--candidate-src", default="src")
    parser.add_argument("--lib", default="polars", choices=["pandas", "polars"])
    parser.add_argument("--workloads", default="all_tel,notebook4,driver_tel,fastest_lap_tel")
    parser.add_argument(
        "--scenario", default="good", choices=["good", "damaged", "missing", "nofiles"]
    )
    parser.add_argument("--out", default=None)
    args = parser.parse_args()
    args.link_mbps, args.conn_mbps, args.rtt_ms, args.log_paths = 100.0, 50.0, 0.0, False

    sys.path.insert(0, str(Path(args.candidate_src).resolve()))
    files, gz = harness._load_files(args.cache, False, 19)
    if args.scenario != "nofiles":
        files.update(harness._tree_files(sys.executable, args.candidate_src, args.cache, 19))
    _damage(files, args.scenario)
    server = harness.LocalCDN(files, gz, args)
    server.start()
    base = f"http://127.0.0.1:{server.port}/gh/TracingInsights"
    trees = {"control": args.control_src, "candidate": args.candidate_src}
    summary: dict[str, dict] = {}
    failed = False
    for workload in args.workloads.split(","):
        runs: dict[str, dict] = {}
        folders: dict[str, str] = {}
        for arm, src in trees.items():
            folders[arm] = tempfile.mkdtemp(prefix=f"tif1-p2-{arm}-")
            server.requests.clear()
            runs[f"{arm}_cold"] = _run(workload, args.lib, src, base, folders[arm], offline=False)
            runs[f"{arm}_cold"]["requests"] = dict(server.requests)
            runs[f"{arm}_warm"] = _run(workload, args.lib, src, base, folders[arm], offline=True)
        runs["cross"] = _run(
            workload, args.lib, trees["control"], base, folders["candidate"], offline=True
        )
        for folder in folders.values():
            shutil.rmtree(folder, ignore_errors=True)
        equal = {
            "cold": runs["control_cold"]["digest"] == runs["candidate_cold"]["digest"],
            "warm": runs["control_warm"]["digest"] == runs["candidate_warm"]["digest"],
            "cross": runs["control_warm"]["digest"] == runs["cross"]["digest"],
            "cold_is_warm": runs["candidate_cold"]["digest"] == runs["candidate_warm"]["digest"],
        }
        failed = failed or not (equal["cold"] and equal["warm"] and equal["cross"])
        summary[workload] = {"equal": equal, "runs": runs}
        memory = {name: run.get("maxrss_mb") for name, run in runs.items()}
        label = f"[{args.lib} {args.scenario}] {workload:16s}"
        print(f"{label} {equal}  maxrss MB {memory}", flush=True)
        print(f"    requests control {runs['control_cold']['requests']}", flush=True)
        print(f"    requests candidate {runs['candidate_cold']['requests']}", flush=True)
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(
            json.dumps({"lib": args.lib, "scenario": args.scenario, "summary": summary}, indent=1)
            + "\n",
            encoding="utf-8",
        )
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()

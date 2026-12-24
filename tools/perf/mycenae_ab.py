"""Interleaved control/candidate A/B over the flows of mycenae_survey.py (or of --survey).

Every run is a fresh offline process on the cache in TIF1_CACHE_DIR; the arm
order alternates per pair. Prints, per step, the first-call medians and the
pairs the candidate won. Run it through tools/perf/heavy.py.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

SURVEY = Path(__file__).with_name("mycenae_survey.py")


def _run(flow: str, lib: str, src: str, survey: Path) -> dict:
    env = dict(os.environ, PYTHONPATH=str(Path(src).resolve()), TIF1_OFFLINE_MODE="true")
    start = time.perf_counter()
    proc = subprocess.run(
        [sys.executable, str(survey), "--child", flow, lib],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    wall = (time.perf_counter() - start) * 1000
    line = next((x[2:] for x in proc.stdout.splitlines() if x.startswith("@@")), None)
    if line is None:
        raise RuntimeError(f"{flow}/{lib} ({src}): {proc.stderr[-1500:]}")
    record: dict = {"wall": wall}
    for key, value in json.loads(line).items():
        if isinstance(value, list) and value and isinstance(value[0], (int, float)):
            record[key] = value[0]
            if len(value) > 1:
                record[f"{key} (2nd)"] = value[1]
        elif isinstance(value, (int, float)):
            record[key] = value
    return record


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--control-src", required=True)
    parser.add_argument("--candidate-src", required=True)
    parser.add_argument("--lib", default="pandas", choices=["pandas", "polars"])
    parser.add_argument("--pairs", type=int, default=8)
    parser.add_argument("--flows", required=True)
    parser.add_argument("--out")
    parser.add_argument("--survey", type=Path, default=SURVEY, help="script with the flows")
    args = parser.parse_args()
    arms = {"control": args.control_src, "candidate": args.candidate_src}
    summary: dict = {}
    for flow in args.flows.split(","):
        runs: dict[str, list[dict]] = {"control": [], "candidate": []}
        for i in range(args.pairs):
            for arm in ("control", "candidate") if i % 2 == 0 else ("candidate", "control"):
                runs[arm].append(_run(flow, args.lib, arms[arm], args.survey))
        steps = [k for k in runs["control"][0] if k in runs["candidate"][0]]
        table = {}
        for step in steps:
            a = [r[step] for r in runs["control"] if step in r]
            b = [r[step] for r in runs["candidate"] if step in r]
            wins = sum(y < x for x, y in zip(a, b, strict=False))
            table[step] = [round(statistics.median(a), 1), round(statistics.median(b), 1), wins]
        summary[flow] = table
        print(f"== {flow} [{args.lib}] control -> candidate (pairs won of {args.pairs})")
        for step, (a, b, wins) in table.items():
            print(f"  {step:36} {a:9} -> {b:9}  {wins}")
    if args.out:
        Path(args.out).write_text(
            json.dumps({"lib": args.lib, "pairs": args.pairs, "flows": summary}, indent=1) + "\n",
            encoding="utf-8",
        )


if __name__ == "__main__":
    main()

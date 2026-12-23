"""Fresh-process A/B and figure parity for ``plot_race_launch_ratings`` (Mycenae M1).

Offline, on the primed cache in TIF1_CACHE_DIR; run it through ``heavy.py``.

    # interleaved timing: call 1, call 2, savefig, process wall (JSON lines appended to --out)
    python tools/perf/mycenae_m1_ab.py ab --control-src C/src --candidate-src M/src \
        --pairs 2 --start 0 --out runs.jsonl
    python tools/perf/mycenae_m1_ab.py table --out runs.jsonl
    # digest of limits, artists and Agg pixels per case; exit 1 when an arm differs
    python tools/perf/mycenae_m1_ab.py parity --control-src C/src --candidate-src M/src --cases 0,1

Split the pairs over several wrapper calls with ``--start`` so one job stays short.
The first arm alternates with the pair number.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

#: (session, keyword arguments, savefig dpi or None); the parity cases.
CASES = (
    ("R", {}, 300),
    ("R", {"color_scheme": "light"}, None),
    ("Q", {}, None),
    ("Q", {"color_scheme": "light"}, None),
    ("R", {"speed_range": (100, 200)}, None),
    ("R", {"drivers": ["VER", "NOR", "PIA"]}, None),
    ("R", {"figsize": (7, 7)}, None),
    ("Q", {"figsize": (9, 6), "color_scheme": "light", "speed_threshold": 100}, None),
    ("R", {"color_scheme": None, "speed_threshold": 200}, None),
)


def _setup():
    import matplotlib as mpl

    mpl.use("Agg")
    from tif1 import charts

    return charts


def _digest(session: str, kwargs: dict, dpi: int | None) -> dict:
    import io

    charts = _setup()
    fig, ax = charts.plot_race_launch_ratings(2025, 4, session, **kwargs)
    out: dict = {"xlim_before_draw": [v.hex() for v in map(float, ax.get_xlim())]}
    fig.canvas.draw()
    out["xlim"] = [v.hex() for v in map(float, ax.get_xlim())]
    out["ylim"] = [v.hex() for v in map(float, ax.get_ylim())]
    out["position"] = [float(v).hex() for v in ax.get_position().bounds]
    out["texts"] = [
        (
            t.get_text(),
            t.get_ha(),
            t.get_color(),
            [float(v).hex() for v in t.get_window_extent().bounds],
        )
        for t in [*ax.texts, *fig.texts, *ax.get_yticklabels(), *ax.get_xticklabels()]
    ]
    out["anchors"] = [(t.xy, [float(v) for v in t.xyann]) for t in ax.texts]
    out["bars"] = [[float(v).hex() for v in p.get_bbox().bounds] for p in ax.patches]
    out["children"] = [type(c).__name__ for c in ax.get_children()]
    out["images"] = [
        [float(v).hex() for v in a.get_window_extent(fig.canvas.get_renderer()).bounds]
        for a in ax.artists
    ]
    out["pixels"] = hashlib.sha1(bytes(fig.canvas.buffer_rgba())).hexdigest()
    if dpi:
        buffer = io.BytesIO()
        fig.savefig(buffer, dpi=dpi, format="raw")
        out["saved"] = hashlib.sha1(buffer.getvalue()).hexdigest()
    return out


def _time() -> dict:
    import io

    charts = _setup()
    out = {}
    for name in ("call1", "call2"):
        start = time.perf_counter()
        fig, _ = charts.plot_race_launch_ratings(2025, 4, "R")
        out[name] = (time.perf_counter() - start) * 1000
    start = time.perf_counter()
    fig.savefig(io.BytesIO(), format="png", dpi=100)
    out["savefig"] = (time.perf_counter() - start) * 1000
    return out


def _child(src: str, *args: str) -> tuple[dict, float]:
    env = dict(os.environ, PYTHONPATH=str(Path(src).resolve()), TIF1_OFFLINE_MODE="true")
    start = time.perf_counter()
    proc = subprocess.run(
        [sys.executable, __file__, "child", *args],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    wall = (time.perf_counter() - start) * 1000
    line = next((x[2:] for x in proc.stdout.splitlines() if x.startswith("@@")), None)
    if line is None:
        raise RuntimeError(f"{src}: {proc.stderr[-1500:]}")
    return json.loads(line), wall


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["ab", "table", "parity", "child"])
    parser.add_argument("case", nargs="?")
    parser.add_argument("--control-src")
    parser.add_argument("--candidate-src")
    parser.add_argument("--pairs", type=int, default=2)
    parser.add_argument("--start", type=int, default=0)
    parser.add_argument("--cases", default=",".join(map(str, range(len(CASES)))))
    parser.add_argument("--out")
    args = parser.parse_args()
    if args.mode == "child":
        result = _time() if args.case is None else _digest(*CASES[int(args.case)])
        print("@@" + json.dumps(result))
        return 0
    arms = {"control": args.control_src, "candidate": args.candidate_src}
    if args.mode == "ab":
        with Path(args.out).open("a", encoding="utf-8") as sink:
            for pair in range(args.start, args.start + args.pairs):
                for arm in list(arms) if pair % 2 == 0 else list(arms)[::-1]:
                    record, wall = _child(arms[arm])
                    sink.write(
                        json.dumps({"pair": pair, "arm": arm, "wall": wall, **record}) + "\n"
                    )
                    print(pair, arm, round(wall), {k: round(v) for k, v in record.items()})
        return 0
    if args.mode == "table":
        rows = [json.loads(x) for x in Path(args.out).read_text(encoding="utf-8").splitlines()]
        runs = {arm: {r["pair"]: r for r in rows if r["arm"] == arm} for arm in arms}
        pairs = sorted(runs["control"].keys() & runs["candidate"].keys())
        for step in ("call1", "call2", "savefig", "wall"):
            a = [runs["control"][p][step] for p in pairs]
            b = [runs["candidate"][p][step] for p in pairs]
            wins = sum(y < x for x, y in zip(a, b, strict=True))
            print(
                f"{step:8} {statistics.median(a):8.0f} -> {statistics.median(b):8.0f}  {wins}/{len(pairs)}"
            )
        return 0
    status = 0
    for case in args.cases.split(","):
        control, candidate = (_child(src, case)[0] for src in arms.values())
        differs = [key for key in control if control[key] != candidate[key]]
        status |= bool(differs)
        print(
            f"case {case} {CASES[int(case)]}: {'DIFFERS ' + str(differs) if differs else 'identical'}"
        )
    return status


if __name__ == "__main__":
    sys.exit(main())

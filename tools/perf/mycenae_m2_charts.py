"""Time, profile or digest the four charts of Mycenae M2 in one fresh process.

    PYTHONPATH=<tree>/src TIF1_CACHE_DIR=... TIF1_OFFLINE_MODE=true MPLBACKEND=Agg \
        python tools/perf/mycenae_m2_charts.py time|profile|digest|ab [--charts a,b] [--session R]

``time`` prints the first call, the first ``savefig`` and the second call (ms) per
chart, after the imports and one session load, plus the number of canvas draws of
the first call. ``profile`` prints the cumulative cProfile rows of the second call.
``digest`` prints one line per chart variant: the artists, the text positions
before any further draw, and the SHA-1 of the Agg pixels and of a tight PNG.
Run it with each tree's PYTHONPATH and diff the two outputs. ``ab`` runs ``time``
for one chart per fresh process, control (``--control-src``) and candidate
(``--candidate-src``) interleaved, and prints medians and pairs won.
"""

import argparse
import cProfile
import hashlib
import io
import json
import os
import pstats
import statistics
import subprocess
import sys
import time
from pathlib import Path

import matplotlib as mpl

mpl.use("Agg")

CHARTS = (
    "plot_top_speeds",
    "plot_throttle_distance",
    "plot_downforce_levels",
    "plot_telemetry_comparison",
)


VARIANTS: tuple[dict, ...] = (
    {},
    {"color_scheme": "light"},
    {"color_scheme": None},
    {"color_scheme": "fastf1"},
    {"figsize": (6, 5)},
)
EXTRA: dict[str, tuple[dict, ...]] = {
    "plot_top_speeds": ({"speed_trap": "SpeedST"}, {"teams": ["McLaren", "Ferrari"]}),
    "plot_throttle_distance": ({"drivers": ["VER", "NOR", "HAM"]}, {"throttle_threshold": 50}),
    "plot_downforce_levels": ({"drivers": ["VER", "NOR", "HAM"]}, {"drivers": ["VER"]}),
    "plot_telemetry_comparison": (
        {"drivers": ["HAM", "LEC"]},
        {"distance_min": 0, "distance_max": 6000},
    ),
}


def digest(names: list[str], session: str) -> None:
    """Print one digest line per chart variant."""
    import matplotlib.pyplot as plt
    from corinth_plot_bench import _digest_figure

    from tif1 import charts

    for name in names:
        for kwargs in VARIANTS + EXTRA.get(name, ()):
            plt.rcdefaults()
            fig, _ = getattr(charts, name)(2025, 4, session, **kwargs)
            texts = [
                [t.get_text(), *map(float, t.get_position()), str(t.get_color())]
                for ax in fig.axes
                for t in (ax.title, ax.xaxis.label, ax.yaxis.label, *ax.texts)
            ]
            png = io.BytesIO()
            record = {
                "texts": texts,
                "containers": [
                    [type(c).__name__ + str(len(c)) for c in ax.containers] for ax in fig.axes
                ],
                "figure": _digest_figure(fig),
            }
            fig.savefig(png, format="png", dpi=100, bbox_inches="tight")
            record["png"] = hashlib.sha1(png.getvalue()).hexdigest()
            print(f"{session} {name} {kwargs} {json.dumps(record, default=str)}", flush=True)
            plt.close(fig)


def ab(args) -> None:
    """Interleaved fresh-process A/B, one chart per process."""
    arms = {"control": args.control_src, "candidate": args.candidate_src}
    summary: dict = {}
    for name in args.charts.split(","):
        runs: dict[str, list[dict]] = {arm: [] for arm in arms}
        for pair in range(args.pairs):
            for arm in sorted(arms, reverse=pair % 2 == 0):
                env = dict(os.environ, PYTHONPATH=str(Path(arms[arm]).resolve()))
                command = [sys.executable, __file__, "time", "--charts", name]
                start = time.perf_counter()
                proc = subprocess.run(
                    [*command, "--session", args.session],
                    capture_output=True,
                    text=True,
                    env=env,
                    check=True,
                )
                wall = (time.perf_counter() - start) * 1000
                line = next(x[2:] for x in proc.stdout.splitlines() if x.startswith("@@"))
                call, save, second = json.loads(line)[name]
                runs[arm].append(
                    {
                        "first call": call,
                        "first savefig": save,
                        "call + savefig": call + save,
                        "second call": second,
                        "process wall": wall,
                    }
                )
        table = {}
        for step in runs["control"][0]:
            a, b = ([run[step] for run in runs[arm]] for arm in arms)
            wins = sum(y < x for x, y in zip(a, b, strict=True))
            table[step] = [round(statistics.median(a), 1), round(statistics.median(b), 1), wins]
            a_ms, b_ms, _ = table[step]
            print(f"{name:28} {step:16} {a_ms:8} -> {b_ms:8}  {wins}/{args.pairs}", flush=True)
        summary[name] = table
    if args.out:
        record = {"session": args.session, "pairs": args.pairs, "charts": summary}
        Path(args.out).write_text(json.dumps(record, indent=1) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["time", "profile", "digest", "ab"])
    parser.add_argument("--charts", default=",".join(CHARTS))
    parser.add_argument("--session", default="R")
    parser.add_argument("--rows", type=int, default=45)
    parser.add_argument("--control-src")
    parser.add_argument("--candidate-src")
    parser.add_argument("--pairs", type=int, default=8)
    parser.add_argument("--out")
    args = parser.parse_args()
    if args.mode == "ab":
        ab(args)
        return
    if args.mode == "digest":
        digest(args.charts.split(","), args.session)
        return

    import matplotlib.pyplot as plt
    from matplotlib.backends.backend_agg import FigureCanvasAgg

    import tif1
    from tif1 import charts

    draws = [0]
    original = FigureCanvasAgg.draw

    def counted(self):
        draws[0] += 1
        return original(self)

    FigureCanvasAgg.draw = counted
    tif1.get_session(2025, 4, args.session, lib="pandas").load()
    out: dict = {}
    for name in args.charts.split(","):
        call = getattr(charts, name)
        times = []
        for index in range(2):
            profiler = cProfile.Profile() if args.mode == "profile" and index else None
            draws[0] = 0
            start = time.perf_counter()
            if profiler:
                profiler.enable()
            fig, _ = call(2025, 4, args.session)
            if profiler:
                profiler.disable()
            times.append(round((time.perf_counter() - start) * 1000, 1))
            if index == 0:
                out[f"{name} draws"] = draws[0]
            if profiler:
                text = io.StringIO()
                pstats.Stats(profiler, stream=text).sort_stats("cumulative").print_stats(args.rows)
                print(f"##### {name}")
                print("\n".join(line[:130] for line in text.getvalue().splitlines()[4:]))
            if index == 0:
                start = time.perf_counter()
                fig.savefig(io.BytesIO(), format="png", dpi=100, bbox_inches="tight")
                times.append(round((time.perf_counter() - start) * 1000, 1))
        plt.close("all")
        out[name] = times
    print("@@" + json.dumps(out))


if __name__ == "__main__":
    main()

"""What one tif1 chart costs over matplotlib alone, from process start to PNG.

Fresh processes, interleaved, whole-process wall in ms. Arms:

- ``mpl``: ``import matplotlib.pyplot``, one empty figure of the chart's size, ``savefig``.
- ``mpl_pandas``: the same after ``import pandas`` (every chart reads a pandas session).
- ``hand``: ``mpl_pandas`` plus the chart's own artists, drawn from an ``.npz`` file without tif1.
  ``--prepare`` writes that file and checks that both PNGs have the same pixels.
- ``hand_nogc``: ``hand`` with the collector off during the imports and the heap frozen at exit, as in tif1.
- ``tif1``: ``tif1.plot_*(2025, 4, "R", save_path=...)``.

``hand - mpl_pandas`` is matplotlib drawing the chart, ``tif1 - hand_nogc`` is what tif1 owns (less the PNG
encoder setting, which ``hand`` leaves at Pillow's default).

Usage (TIF1_CACHE_DIR primed, offline, MPLBACKEND=Agg):
    python tools/perf/nemea_chart_floor.py --prepare --work DIR
    python tools/perf/nemea_chart_floor.py \
        --work DIR --pairs 8 [--charts plot_speed_traces] [--tree control=DIR/src] [--out FILE]
``--tree NAME=SRC`` (repeatable) adds the ``tif1`` script on another tree; every tree and ``tif1`` are
compared with the first one.
The annotated chart needs the session's ``corners.json`` in the cache; ``--seed-corners`` writes 15 made-up
corners there, so use it on a copy of the cache only.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

CHARTS = {
    "plot_speed_traces": (12, 6),
    "plot_annotated_speed_trace": (12, 6),
    "plot_driver_laptimes": (10, 8),
}

MPL = """
import matplotlib.pyplot as plt
fig, ax = plt.subplots(figsize={size})
fig.savefig({png!r}, dpi=150, bbox_inches="tight")
"""

THEME = """
import numpy as np
import matplotlib.pyplot as plt
import pandas
rc = plt.rcParams
for key in ("axes.facecolor", "figure.facecolor", "legend.facecolor"):
    rc[key] = "#011627"
for key in ("axes.edgecolor", "axes.labelcolor", "xtick.color", "ytick.color", "text.color", "legend.edgecolor"):
    rc[key] = "lime"
rc["axes.spines.top"] = rc["axes.spines.right"] = False
rc["ytick.major.size"] = 0
data = np.load({npz!r})
def end(fig, ax, title):
    fig.suptitle(title, fontsize=14, fontweight="bold")
    ax.grid(color="lime", which="major", axis="both", alpha=0.3)
    fig.tight_layout()
    fig.savefig({png!r}, dpi=150, bbox_inches="tight")
fig, ax = plt.subplots(figsize={size})
"""

HAND = {
    "plot_speed_traces": """
for i in range(2):
    ax.plot(data[f"x{i}"], data[f"y{i}"], color=str(data[f"color{i}"]), label=str(data[f"label{i}"]), linewidth=2)
ax.set_xlabel("Distance (m)", fontsize=12)
ax.set_ylabel("Speed (km/h)", fontsize=12)
ax.legend(fontsize=11)
end(fig, ax, str(data["title"]))
""",
    "plot_annotated_speed_trace": """
x, y = data["x0"], data["y0"]
ax.plot(x, y, color=str(data["color0"]), label=str(data["label0"]), linewidth=2)
low, high = y.min(), y.max()
ax.vlines(x=data["corner_x"], ymin=low - 20, ymax=high + 20, linestyles="dotted", colors="grey")
for position, text in zip(data["corner_x"].tolist(), data["corner_text"].tolist()):
    ax.text(position, low - 30, text, va="center_baseline", ha="center", size="small")
ax.set_xlabel("Distance (m)", fontsize=12)
ax.set_ylabel("Speed (km/h)", fontsize=12)
ax.legend(fontsize=11)
ax.set_ylim(low - 40, high + 20)
end(fig, ax, str(data["title"]))
""",
    "plot_driver_laptimes": """
import timple
from matplotlib.lines import Line2D
timple.Timple(converter="concise", formatter_args=dict(show_offset_zero=False,
    formats=["%d %d ay", "%H:00", "%H:%m", "%M:%s.0", "%M:%s.%ms"])).enable()
points = ax.scatter(data["x"], data["y"].astype("m8[ns]"), s=80, linewidth=0, edgecolor="w")
points.set_facecolor(data["face"])
for color, label in zip(data["legend_colors"].tolist(), data["legend_labels"].tolist()):
    ax.add_artist(Line2D([], [], linestyle="", marker="o", markersize=np.sqrt(80), markerfacecolor=color,
        markeredgewidth=0, label=label, color=color, markeredgecolor="w"))
ax.legend(title="Compound")
ax.set_xlabel("Lap Number", fontsize=12)
ax.set_ylabel("Lap Time", fontsize=12)
ax.invert_yaxis()
for spine in ax.spines.values():
    spine.set_visible(False)
end(fig, ax, str(data["title"]))
""",
}

TIF1 = """
import time
import tif1
chart = tif1.{chart}
start = time.perf_counter()
chart(2025, 4, "R", save_path={png!r})
print((time.perf_counter() - start) * 1000)
"""


def _script(arm: str, chart: str, work: Path) -> str:
    png = str(work / f"{chart}_{arm}.png")
    if arm not in ("mpl", "mpl_pandas", "hand", "hand_nogc"):
        return TIF1.format(chart=chart, png=png)
    if arm.startswith("hand"):
        theme = THEME
        if arm == "hand_nogc":
            on = "import pandas\ngc.freeze(); gc.unfreeze(); gc.enable(); atexit.register(gc.freeze)\n"
            theme = "import atexit, gc; gc.disable()" + THEME.replace("import pandas\n", on)
        return (theme + HAND[chart]).format_map(
            _Fields(npz=str(work / f"{chart}.npz"), png=png, size=CHARTS[chart])
        )
    head = "import pandas\n" if arm == "mpl_pandas" else ""
    return head + MPL.format(size=CHARTS[chart], png=png)


class _Fields(dict):
    def __missing__(self, key: str) -> str:
        return "{" + key + "}"


def _seed_corners() -> None:
    import tif1
    from tif1.cache import get_cache

    numbers = list(range(1, 16))
    corners = {
        "CornerNumber": numbers,
        "X": [100.0 * n for n in numbers],
        "Y": [50.0 * n for n in numbers],
        "Angle": [10.0 * n for n in numbers],
        "Distance": [350.0 * n for n in numbers],
        "Rotation": 92.0,
    }
    path = tif1.get_session(2025, 4, "R").api_path.rstrip("/")
    get_cache().set(f"{path}/corners.json", corners)


def _prepare(work: Path) -> None:
    """Write each chart's data from tif1's own figure, then compare the two PNGs."""
    import numpy as np
    from matplotlib.colors import to_hex
    from PIL import Image

    import tif1

    for chart in CHARTS:
        fig, ax = getattr(tif1, chart)(2025, 4, "R", save_path=str(work / f"{chart}_tif1.png"))
        data: dict = {"title": fig.get_suptitle()}
        for i, line in enumerate(ax.get_lines()):
            data[f"x{i}"], data[f"y{i}"] = line.get_xdata(), line.get_ydata()
            data[f"color{i}"], data[f"label{i}"] = to_hex(line.get_color()), line.get_label()
        if chart == "plot_annotated_speed_trace":
            data["corner_x"] = np.array([text.get_position()[0] for text in ax.texts])
            data["corner_text"] = np.array([text.get_text() for text in ax.texts])
        elif chart == "plot_driver_laptimes":
            offsets = ax.collections[0].get_offsets()
            days = np.asarray(offsets[:, 1])
            data = {
                "title": fig.get_suptitle(),
                "x": np.asarray(offsets[:, 0]),
                "y": np.round(days * 86400e3).astype("m8[ms]"),
                "face": ax.collections[0].get_facecolors(),
                "legend_colors": np.array([to_hex(ln.get_color()) for ln in ax.get_lines()]),
                "legend_labels": np.array([ln.get_label() for ln in ax.get_lines()]),
            }
        np.savez(work / f"{chart}.npz", **data)
        subprocess.run([sys.executable, "-c", _script("hand", chart, work)], check=True)
        pixels = [np.asarray(Image.open(work / f"{chart}_{arm}.png")) for arm in ("tif1", "hand")]
        same = pixels[0].shape == pixels[1].shape and bool((pixels[0] == pixels[1]).all())
        print(f"{chart}: hand-drawn pixels {'equal' if same else 'DIFFER'} {pixels[0].shape}")


def _run(script: str, src: str | None) -> tuple[float, float | None]:
    """Whole-process wall, and the time of the chart call after the imports (tif1 arms)."""
    env = dict(os.environ, MPLBACKEND="Agg", TIF1_OFFLINE_MODE="true")
    if src:
        env["PYTHONPATH"] = str(Path(src).resolve())
    start = time.perf_counter()
    proc = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, env=env, check=False
    )
    wall = (time.perf_counter() - start) * 1000
    if proc.returncode:
        raise RuntimeError(proc.stderr[-1500:])
    return wall, float(proc.stdout) if proc.stdout else None


def _line(name: str, values: list[float], first: list[float] | None) -> str:
    line = f"  {name:18} median {statistics.median(values):7.1f}  min {min(values):7.1f}"
    if first is not None:
        line += f"  won {sum(b < a for a, b in zip(first, values, strict=True))}"
    return line


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--prepare", action="store_true")
    parser.add_argument("--seed-corners", action="store_true")
    parser.add_argument("--pairs", type=int, default=8)
    parser.add_argument("--charts", default=",".join(CHARTS))
    parser.add_argument("--arms", default="mpl,mpl_pandas,hand,hand_nogc,tif1")
    parser.add_argument("--tree", action="append", default=[], metavar="NAME=SRC")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    args.work = args.work.resolve()
    if args.seed_corners:
        _seed_corners()
    if args.prepare:
        _prepare(args.work)
        return
    arms = args.arms.split(",")
    trees = dict(tree.split("=", 1) for tree in args.tree)
    arms = [*trees, *arms]
    summary = {}
    for chart in args.charts.split(","):
        walls: dict[str, list[float]] = {arm: [] for arm in arms}
        calls: dict[str, list[float]] = {arm: [] for arm in arms}
        for i in range(args.pairs + 1):
            for arm in arms if i % 2 else reversed(arms):
                wall, call = _run(_script(arm, chart, args.work), trees.get(arm))
                if i:  # the first round only warms the files
                    walls[arm].append(wall)
                    if call is not None:
                        calls[arm].append(call)
        print(f"== {chart} ({args.pairs} rounds)")
        for arm in arms:
            compared = bool(trees) and arm != arms[0] and bool(calls[arm])
            print(_line(arm, walls[arm], walls[arms[0]] if compared else None))
            if calls[arm]:
                print(_line(f"{arm} (call)", calls[arm], calls[arms[0]] if compared else None))
        summary[chart] = {
            arm: {
                "wall": [round(x, 1) for x in walls[arm]],
                "call": [round(x, 1) for x in calls[arm]],
            }
            for arm in arms
        }
    if args.out:
        args.out.write_text(json.dumps(summary, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()

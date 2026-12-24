"""Compare the figures of two trees: every tif1 chart, artist by artist and pixel by pixel.

    PYTHONPATH=<tree>/src python tools/perf/nemea_chart_parity.py --out a.json   # once per tree
    python tools/perf/nemea_chart_parity.py --compare a.json b.json

Each case records the figure digest of ``corinth_plot_bench.py`` (artists, limits, ticks, legend, Agg
pixels; only artist types, limits and pixels for figures with line or mesh collections), the saved PNG's
decoded pixels, mode and metadata, and its size in bytes. Cases that raise record
the exception. ``--compare`` fails on any difference other than the size, which it sums up.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import tempfile
import time
import warnings
from pathlib import Path

import matplotlib as mpl

mpl.use("Agg")

SESSIONS = ((2025, 4, "R"), (2025, 4, "Q"), (2025, 1, "R"), (2025, 4, "FP2"), (2010, 14, "R"))
LAPTIMES = (
    {"drivers": ["VER"]},
    {"drivers": ["Verstappen", "Norris"], "laptime_cutoff": None, "include_deleted": True},
    {"drivers": ["1", "16"], "color_scheme": "light"},
    {"laptime_cutoff": 1.0},
    {"laptime_cutoff": 1.3, "color_scheme": "fastf1"},
)


def _record(name: str, args: tuple, kwargs: dict, png: Path) -> dict:
    import matplotlib.pyplot as plt
    import numpy as np
    from corinth_plot_bench import _digest_figure
    from PIL import Image

    import tif1

    mpl.rcParams.update(mpl.rcParamsDefault)
    png.unlink(missing_ok=True)
    try:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            fig, _ = getattr(tif1, name)(*args, save_path=str(png), **kwargs)
        size = png.stat().st_size
        with Image.open(png) as image:
            info = {k: str(v) for k, v in image.info.items()}
            pixels = hashlib.sha1(np.asarray(image).tobytes()).hexdigest()
            out = {"mode": image.mode, "shape": image.size, "info": info, "png": pixels}
        out["warnings"] = sorted(str(w.message) for w in caught)
        try:
            out["figure"] = _digest_figure(fig)
        except AttributeError:  # a line or mesh collection, which that digest cannot read
            fig.canvas.draw()
            out["figure"] = {
                "pixels": hashlib.sha1(bytes(fig.canvas.buffer_rgba())).hexdigest(),
                "limits": [[*ax.get_xlim(), *ax.get_ylim()] for ax in fig.axes],
                "artists": [[type(a).__name__ for a in ax.get_children()] for ax in fig.axes],
            }
        return {"same": out, "bytes": size}
    except Exception as error:
        return {"same": f"{type(error).__name__}: {error}"}
    finally:
        plt.close("all")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path)
    parser.add_argument("--compare", nargs=2, type=Path)
    parser.add_argument("--charts", help="comma-separated; default all")
    args = parser.parse_args()
    if args.compare:
        a, b = (json.loads(path.read_text(encoding="utf-8")) for path in args.compare)
        differ = [
            k
            for k in sorted(a.keys() | b.keys())
            if a.get(k, {}).get("same") != b.get(k, {}).get("same")
        ]
        drawn = [k for k in a if "bytes" in a[k] and "bytes" in b.get(k, {})]
        for key in differ:
            print("DIFFERS", key, str(a.get(key))[:200], "|", str(b.get(key))[:200])
        ratios = {k: b[k]["bytes"] / a[k]["bytes"] for k in drawn}
        total = [sum(x[k]["bytes"] for k in drawn) for x in (a, b)]
        print(
            f"{len(differ)} of {len(a)} cases differ; {len(drawn)} drawn; bytes {total[0]} -> {total[1]}"
        )
        raised = sum(isinstance(record["same"], str) for record in b.values())
        print(
            f"{raised} cases raise the same error in both trees"
            if not differ
            else f"{raised} cases raise"
        )
        for key in sorted(ratios, key=ratios.__getitem__):
            print(f"  size x{ratios[key]:.2f} {a[key]['bytes'] // 1024:6} KB  {key}")
        return bool(differ)

    import tif1

    names = (
        args.charts.split(",")
        if args.charts
        else [n for n in tif1.charts.__all__ if n.startswith("plot_")]
    )
    records = {}
    start = time.perf_counter()
    with tempfile.TemporaryDirectory() as folder:
        png = Path(folder) / "chart.png"
        for name in names:
            for session in SESSIONS:
                records[f"{name} {session}"] = _record(name, session, {}, png)
        if "plot_driver_laptimes" in names:
            for kwargs in LAPTIMES:
                records[f"plot_driver_laptimes {kwargs}"] = _record(
                    "plot_driver_laptimes", SESSIONS[0], kwargs, png
                )
    print(f"{len(records)} cases in {time.perf_counter() - start:.0f} s")
    if args.out:
        args.out.write_text(json.dumps(records) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())

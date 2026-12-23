"""Mycenae M3: the lap-time distribution and heatmap charts, timings and figure digests.

Child modes (each one a fresh, offline process on the cache in TIF1_CACHE_DIR):

    python tools/perf/mycenae_m3_charts.py bench distribution|heatmap
        First and second call, savefig and the seaborn/scipy imports, one JSON line.
    python tools/perf/mycenae_m3_charts.py digest OUT.json
        Artists, axis state and Agg pixels of both charts over the race and the
        qualifying session and several argument sets, before and after a draw,
        after a resize and at a second dpi.

Drivers:

    python tools/perf/mycenae_m3_charts.py ab --control-src A/src --candidate-src B/src \
        --charts distribution,heatmap [--pairs 8] [--out FILE]
    python tools/perf/mycenae_m3_charts.py compare A.json B.json

Run the first three through tools/perf/heavy.py.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import statistics
import subprocess
import sys
import time
import warnings
from pathlib import Path

NAMES = {"distribution": "plot_laptimes_distribution", "heatmap": "plot_laptime_heatmap"}
CASES = [
    ("distribution", "R", {}),
    ("distribution", "Q", {}),
    ("distribution", "R", {"n_drivers": 20, "laptime_cutoff": 1.04}),
    ("distribution", "R", {"n_drivers": 3, "laptime_cutoff": None, "color_scheme": None}),
    ("distribution", "R", {"figsize": (5, 4), "color_scheme": "light"}),
    ("heatmap", "R", {}),
    ("heatmap", "Q", {}),
    ("heatmap", "R", {"xticklabels": 1, "color_scheme": None, "figsize": (6, 4)}),
    ("heatmap", "R", {"xticklabels": [1, 2, 3], "cmap": "viridis", "laptime_cutoff": None}),
    ("heatmap", "R", {"cmap": "rocket", "include_pit_laps": True, "include_deleted": True}),
]


def _hash(values) -> str:
    import numpy as np

    array = np.ma.filled(values, np.nan) if np.ma.isMaskedArray(values) else np.asarray(values)
    if array.dtype == object:
        return repr(array.tolist())
    return f"{array.dtype}{array.shape}" + hashlib.sha1(np.ascontiguousarray(array)).hexdigest()


def digest_artists(fig) -> list:
    """Describe every artist and the axis state of a figure without drawing it."""
    from matplotlib.colors import to_rgba

    out = []
    for ax in fig.axes:
        legend = ax.get_legend()
        out.append(
            {
                "children": [type(a).__name__ for a in ax.get_children()],
                "collections": [
                    [
                        type(c).__name__,
                        _hash(c.get_offsets()),
                        [_hash(p.vertices) for p in c.get_paths()][:50],
                        _hash(c.get_facecolors()),
                        _hash(c.get_edgecolors()),
                        _hash(c.get_sizes()) if hasattr(c, "get_sizes") else None,
                        _hash(c.get_linewidths()),
                        None if c.get_array() is None else _hash(c.get_array()),
                        c.get_cmap().name,
                        c.get_clim(),
                        c.get_label(),
                        c.get_zorder(),
                    ]
                    for c in ax.collections
                ],
                "lines": [
                    [
                        _hash(ln.get_xdata()),
                        _hash(ln.get_ydata()),
                        [float(v) for v in to_rgba(ln.get_color())],
                        ln.get_label(),
                        str(ln.get_marker()),
                        float(ln.get_markersize()),
                        [float(v) for v in to_rgba(ln.get_markerfacecolor())],
                        [float(v) for v in to_rgba(ln.get_markeredgecolor())],
                        ln.get_markeredgewidth(),
                        ln.get_zorder(),
                    ]
                    for ln in ax.get_children()
                    if type(ln).__name__ == "Line2D"
                ],
                "labels": [
                    [t.get_text(), t.get_visible(), t.get_rotation(), t.get_fontsize()]
                    for t in (ax.xaxis.label, ax.yaxis.label, ax.title)
                ],
                "ticks": [
                    [t.get_text(), t.get_rotation(), t.get_fontsize(), t.get_ha(), t.get_va()]
                    for t in ax.get_xticklabels() + ax.get_yticklabels()
                ],
                "tickpos": [_hash(ax.get_xticks()), _hash(ax.get_yticks())],
                "limits": [ax.get_xlim(), ax.get_ylim(), list(ax.dataLim.bounds)],
                "autoscale": [ax.get_autoscalex_on(), ax.get_autoscaley_on()],
                "position": list(ax.get_position().bounds),
                "tickers": [
                    type(t).__name__
                    for axis in (ax.xaxis, ax.yaxis)
                    for t in (axis.get_major_locator(), axis.get_major_formatter())
                ],
                "units": [type(axis.get_converter()).__name__ for axis in (ax.xaxis, ax.yaxis)],
                "spines": {k: s.get_visible() for k, s in ax.spines.items()},
                "legend": None
                if legend is None
                else [
                    legend.get_title().get_text(),
                    [t.get_text() for t in legend.get_texts()],
                    [type(h).__name__ for h in legend.legend_handles],
                ],
                "next_color": ax._get_patches_for_fill.get_next_color(),
            }
        )
    return out


def digest_figure(fig) -> dict:
    """Digest a figure as returned, after a draw, after a resize and at another dpi."""

    def pixels() -> str:
        fig.canvas.draw()
        return hashlib.sha1(bytes(fig.canvas.buffer_rgba())).hexdigest()

    record = {"returned": digest_artists(fig)}
    record["pixels"] = pixels()
    record["drawn"] = digest_artists(fig)
    record["pixels_again"] = pixels()
    fig.set_size_inches(7, 5)
    record["pixels_resized"] = pixels()
    buffer = io.BytesIO()
    fig.savefig(buffer, dpi=70, format="png", metadata={"Software": None})
    record["png"] = hashlib.sha1(buffer.getvalue()).hexdigest()
    record["after_save"] = digest_artists(fig)
    return record


def _setup():
    import matplotlib as mpl

    mpl.use("Agg")
    import tif1

    return tif1


def bench(chart: str) -> None:
    """Time one chart in this process."""
    start = time.perf_counter()
    tif1 = _setup()
    func = getattr(tif1, NAMES[chart])
    out = {"import": (time.perf_counter() - start) * 1000}
    for name in ("first", "second"):
        t = time.perf_counter()
        fig, _ = func(2025, 4, "R")
        out[name] = (time.perf_counter() - t) * 1000
    t = time.perf_counter()
    fig.savefig(io.BytesIO(), dpi=100)
    out["savefig"] = (time.perf_counter() - t) * 1000
    out["total"] = (time.perf_counter() - start) * 1000
    out["seaborn"] = float("seaborn" in sys.modules)
    out["scipy_stats"] = float("scipy.stats" in sys.modules)
    print("@@" + json.dumps(out))


def digest(path: str) -> None:
    """Write the digest of every case."""
    import matplotlib as mpl

    tif1 = _setup()
    out = {}
    for chart, session, kwargs in CASES:
        mpl.rcdefaults()
        mpl.use("Agg")
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            try:
                fig, _ = getattr(tif1, NAMES[chart])(2025, 4, session, **kwargs)
                record = digest_figure(fig)
            except Exception as exc:  # an error is part of the answer
                record = {"error": f"{type(exc).__name__}: {exc}"}
        # The swarm warns once per draw and seaborn draws once more: which, not how many.
        record["warnings"] = sorted({f"{w.category.__name__}: {w.message}" for w in caught})
        out[f"{chart} {session} {kwargs}"] = record
        mpl.pyplot.close("all")
    Path(path).write_text(json.dumps(out, indent=1, default=str) + "\n", encoding="utf-8")


def compare(a: str, b: str) -> int:
    """Print the differing parts of two digests."""
    left, right = (json.loads(Path(p).read_text(encoding="utf-8")) for p in (a, b))
    bad = 0
    for case in left:
        diff = [k for k in left[case] if left[case][k] != right[case].get(k)]
        errors = left[case].get("error", "")
        print(f"{'DIFF ' + str(diff) if diff else 'equal'}  {case} {errors}")
        print(f"    warnings: {len(left[case]['warnings'])} vs {len(right[case]['warnings'])}")
        bad += bool(diff)
    print(f"{bad} of {len(left)} cases differ")
    return bad


def ab(args: argparse.Namespace) -> None:
    """Interleave fresh control and candidate processes."""
    arms = {"control": args.control_src, "candidate": args.candidate_src}
    summary = {}
    for chart in args.charts.split(","):
        runs: dict[str, list[dict]] = {"control": [], "candidate": []}
        for i in range(args.pairs):
            for arm in ("control", "candidate") if i % 2 == 0 else ("candidate", "control"):
                env = dict(os.environ, PYTHONPATH=str(Path(arms[arm]).resolve()))
                t = time.perf_counter()
                proc = subprocess.run(
                    [sys.executable, __file__, "bench", chart],
                    capture_output=True,
                    text=True,
                    env=env,
                    check=False,
                )
                wall = (time.perf_counter() - t) * 1000
                line = next((x for x in proc.stdout.splitlines() if x.startswith("@@")), None)
                if line is None:
                    raise RuntimeError(proc.stderr[-1500:])
                runs[arm].append({"wall": wall, **json.loads(line[2:])})
        table = {}
        print(f"== {chart}: control -> candidate (pairs won of {args.pairs})")
        for step in runs["control"][0]:
            a = [r[step] for r in runs["control"]]
            b = [r[step] for r in runs["candidate"]]
            table[step] = [
                round(statistics.median(a), 1),
                round(statistics.median(b), 1),
                sum(y < x for x, y in zip(a, b, strict=True)),
            ]
            print(f"  {step:12} {table[step][0]:8} -> {table[step][1]:8}  {table[step][2]}")
        summary[chart] = table
    if args.out:
        record = {"pairs": args.pairs, "charts": summary}
        Path(args.out).write_text(json.dumps(record, indent=1) + "\n", encoding="utf-8")


def main() -> int:
    """Dispatch the modes listed in the module docstring."""
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)
    sub.add_parser("bench").add_argument("chart", choices=sorted(NAMES))
    sub.add_parser("digest").add_argument("out")
    pair = sub.add_parser("compare")
    pair.add_argument("a")
    pair.add_argument("b")
    run = sub.add_parser("ab")
    run.add_argument("--control-src", required=True)
    run.add_argument("--candidate-src", required=True)
    run.add_argument("--charts", default="distribution,heatmap")
    run.add_argument("--pairs", type=int, default=8)
    run.add_argument("--out")
    args = parser.parse_args()
    if args.mode == "bench":
        bench(args.chart)
    elif args.mode == "digest":
        digest(args.out)
    elif args.mode == "compare":
        return compare(args.a, args.b)
    else:
        ab(args)
    return 0


if __name__ == "__main__":
    sys.exit(main())

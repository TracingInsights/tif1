"""Mycenae M4: chart imports and the G-G diagram, control against candidate.

Run through tools/perf/heavy.py, offline, on a primed cache:

    # interleaved fresh-process A/B; WORKLOAD is import, first_chart or gg
    python tools/perf/mycenae_m4_charts.py ab WORKLOAD CONTROL_SRC CANDIDATE_SRC [PAIRS]
    # figure digests (artists and Agg pixels) of both trees, race and qualifying
    python tools/perf/mycenae_m4_charts.py parity CONTROL_SRC CANDIDATE_SRC
    # every real lap's hull against scipy's (rerun it when scipy's Qhull changes)
    python tools/perf/mycenae_m4_charts.py hull

``import`` is ``import tif1.charts`` alone, ``first_chart`` is
``from tif1.charts import plot_speed_traces`` plus the chart, and ``gg`` the
same with ``plot_gg_diagram`` (called twice). Each arm is a new interpreter.
Pitfall: the A/B prints medians and the pairs the candidate won; a run that
heavy.py paused is not a valid timing.
"""

import hashlib
import json
import os
import statistics
import subprocess
import sys
import time


def _digest(fig) -> str:
    """Hash every artist's data and style, and the rendered pixels."""
    import numpy as np

    fig.canvas.draw()
    parts = [hashlib.sha1(np.asarray(fig.canvas.buffer_rgba()).tobytes()).hexdigest()]
    for ax in fig.axes:
        parts += [type(artist).__name__ for artist in ax.get_children()]
        parts += [repr((ax.get_xlim(), ax.get_ylim(), ax.get_title(), ax.dataLim.bounds))]
        for line in ax.get_lines():
            parts += [
                np.asarray(line.get_xdata()).tobytes().hex(),
                np.asarray(line.get_ydata()).tobytes().hex(),
                repr((line.get_color(), line.get_label(), line.get_linewidth(), line.get_alpha())),
            ]
        for collection in ax.collections:
            parts += [
                np.asarray(collection.get_offsets()).tobytes().hex(),
                repr(collection.get_facecolors().tolist()),
                str(collection.get_label()),
            ]
    return hashlib.sha1("\n".join(parts).encode()).hexdigest()


def child(workload: str) -> None:
    """Run one workload in this interpreter and print its phases as JSON."""
    record: dict = {}
    start = time.perf_counter()

    def lap(name: str) -> None:
        nonlocal start
        now = time.perf_counter()
        record[name] = (now - start) * 1000
        start = now

    if workload == "import":
        import tif1.charts  # noqa: F401

        lap("import")
    elif workload == "parity":
        from tif1 import charts

        for session in ("R", "Q"):
            for kwargs in (
                {},
                {"color_scheme": "light"},
                {"drivers": ["HAM", "ALO", "TSU", "BEA"]},
            ):
                key = f"gg {session} {kwargs}"
                record[key] = _digest(charts.plot_gg_diagram(2025, 4, session, **kwargs)[0])
            record[f"speed {session}"] = _digest(charts.plot_speed_traces(2025, 4, session)[0])
            record[f"track {session}"] = _digest(charts.plot_track_speed_map(2025, 4, session)[0])
    else:
        name = "plot_gg_diagram" if workload == "gg" else "plot_speed_traces"
        plot = getattr(__import__("tif1.charts", fromlist=[name]), name)
        lap("import")
        fig = plot(2025, 4, "R")[0]
        lap("call")
        if workload == "gg":
            plot(2025, 4, "R")
            lap("call (2nd)")
        fig.canvas.draw()
        lap("draw")
        record["scipy"] = "scipy.spatial" in sys.modules
    print("@@" + json.dumps(record))


def hull() -> None:
    """Count, per session, how ``hull_edges`` answers against ``ConvexHull``."""
    import warnings
    from collections import Counter

    import numpy as np
    from scipy.spatial import ConvexHull, QhullError

    import tif1
    from tif1.charts import _acceleration, _common, _hull

    def outcome(lap) -> str:
        try:
            lon, lat = _acceleration.compute_accelerations(lap.get_telemetry().add_distance())
        except ValueError:
            return "no accelerations"
        points = np.column_stack([lat, lon])
        points = points[~np.isnan(points).any(axis=1)]
        if len(points) <= 3:
            return "too few points"
        edges = _hull.hull_edges(points)
        try:
            expected = ConvexHull(points).simplices
        except QhullError:
            return "both decline" if edges is None else "WRONG"
        if edges is None:
            return "left to scipy"
        return "same" if np.array_equal(points[edges], points[expected]) else "WRONG"

    warnings.simplefilter("ignore")
    for identifier in ("Q", "R"):
        session = tif1.get_session(2025, 4, identifier, lib="pandas")
        session.load()
        laps = session.laps
        fastest = (_common.fastest_lap(laps, driver) for driver in laps["Driver"].unique())
        print(identifier, "fastest laps", dict(Counter(map(outcome, fastest))))
        every = (lap for _, lap in laps.iterlaps())
        print(identifier, "all laps", dict(Counter(map(outcome, every))))


def _run(workload: str, src: str) -> dict:
    env = dict(os.environ, PYTHONPATH=src, TIF1_OFFLINE_MODE="true", MPLBACKEND="Agg")
    begin = time.perf_counter()
    done = subprocess.run(
        [sys.executable, __file__, "child", workload],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    wall = (time.perf_counter() - begin) * 1000
    line = next((x[2:] for x in done.stdout.splitlines() if x.startswith("@@")), None)
    if line is None:
        raise RuntimeError(f"{workload} ({src}): {done.stderr[-1500:]}")
    return {"wall": wall, **json.loads(line)}


def main() -> None:
    """Dispatch the sub-command."""
    command, *args = sys.argv[1:]
    if command == "child":
        child(args[0])
        return
    if command == "hull":
        hull()
        return
    if command == "parity":
        control, candidate = (_run("parity", src) for src in args)
        keys = [key for key in control if key != "wall"]
        differing = [key for key in keys if control[key] != candidate[key]]
        print(f"{len(keys)} figures, {len(differing)} differ {differing}")
        return
    workload, control_src, candidate_src = args[:3]
    pairs = int(args[3]) if len(args) > 3 else 8
    runs: dict = {control_src: [], candidate_src: []}
    for pair in range(pairs):
        order = (control_src, candidate_src) if pair % 2 == 0 else (candidate_src, control_src)
        for src in order:
            runs[src].append(_run(workload, src))
    print(f"{workload}: control -> candidate ms (pairs won of {pairs})")
    for step in runs[control_src][0]:
        a = [run[step] for run in runs[control_src]]
        b = [run[step] for run in runs[candidate_src]]
        won = sum(y < x for x, y in zip(a, b, strict=True))
        print(f"  {step:12}{statistics.median(a):9.1f} -> {statistics.median(b):9.1f}  {won}")


if __name__ == "__main__":
    main()

"""Paros P12: the encoder-only fix of the lap start date, on real ``tel.v2`` files.

What it does: encodes every driver of a cached session twice with the tree's encoder: once as it is, once
with ``_find_lap_starts`` replaced by :func:`find_lap_starts_tiebreak`. That function keeps today's rule
(the starts with the most ``interp`` hits of ``rpm``) and, among those, takes the start with the most exact
rows of the predictions that read the dates: the ``x``/``y``/``z`` spline at the rows that are not whole
and the ``distance`` spline at the rows that are not car rows. The start is stored in the file's ``dates``
buffer, so the file format and the decoders do not change. With ``--verify`` every patched file goes
through ``tools/data/encode_driver_telemetry.py``'s ``verify_file`` (whole-file native decoder,
column decoder on the native kernels, numpy twins; mapping bits, pandas and polars frames). Prints the
bytes of both encodings and the encode time.

How to run (sandbox, tree root)::

    $PY tools/perf/paros_p12_encode.py --cache $R/cache/warm --year 2025 \
        --gp "Bahrain Grand Prix" --session Race [--drivers 20] [--verify] [--procs 2]

Pitfalls: the replacement is a monkeypatch of the module function for the worker process only; it reads
the lap's ``x``/``y``/``z``/``distance`` from a module global set before each file. Only IEEE ``+ - * /``
(the codec's own ``_spline_lap``) is used. A lap whose times fall outside the range of
``_date_offsets`` tries all 512 starts, as today.
"""

from __future__ import annotations

import argparse
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any

import numpy as np

HERE = Path(__file__).resolve()
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE.parents[1] / "data"))

import paros_p12_spline as base  # noqa: E402

from tif1.core_utils import columnar_telemetry as ct  # noqa: E402
from tif1.core_utils.constants import columnar_chunk_first_lap  # noqa: E402
from tif1.core_utils.json_utils import decode_telemetry_payload  # noqa: E402

_CURRENT: dict[str, np.ndarray] = {}
_ORIGINAL = ct._find_lap_starts


def _tiebreak_hits(start: int, lap_rows: np.ndarray, ms: np.ndarray, car: np.ndarray) -> int:
    """Exact rows of the date-reading splines of one lap under ``start``."""
    dates = (start + ms * 1_000_000).astype(np.float64)
    hits = 0
    for name in ("x", "y", "z"):
        values = _CURRENT.get(name)
        if values is None:
            continue
        v = values[lap_rows]
        whole = ct._whole(v)
        if whole.all():
            continue
        p = ct._spline_lap(dates[whole], v[whole], dates[~whole])
        hits += int((p.view(np.int64) == v[~whole].view(np.int64)).sum())
    distance = _CURRENT.get("distance")
    if distance is not None and car.any() and not car.all():
        v = distance[lap_rows]
        p = ct._spline_lap(dates[car], v[car], dates[~car])
        hits += int((p.view(np.int64) == v[~car].view(np.int64)).sum())
    return hits


def find_lap_starts_tiebreak(
    time_: np.ndarray, rpm: np.ndarray, anchors: Any, rows: Any
) -> np.ndarray:
    """``_find_lap_starts`` with a tie-break on the splines (see the module docstring)."""
    starts = np.full(rows.sizes.size, ct._DATE_BASE, dtype=np.int64)
    predicted, j0, j1 = ct._interp_rows(anchors)
    lap_of = np.repeat(np.arange(rows.sizes.size), rows.sizes)
    with np.errstate(invalid="ignore"):
        ms_all = np.rint(time_ * 1000.0)
        usable = np.abs(ms_all) < ct._MS_LIMIT
    ns = np.where(usable, ms_all, 0.0).astype(np.int64) * np.int64(1_000_000)
    in_range = (ns >= ct._DATE_NS_MIN) & (ns < ct._DATE_NS_MAX)
    every_offset = np.arange(ct._DATE_CANDIDATES, dtype=np.int64)
    for lap in range(rows.sizes.size):
        mine = lap_of[predicted] == lap
        if not mine.any():
            continue
        at, left, right = predicted[mine], j0[mine], j1[mine]
        if not (usable[at].all() and usable[left].all() and usable[right].all()):
            continue
        tried = every_offset
        if in_range[at].all() and in_range[left].all() and in_range[right].all():
            tried = ct._date_offsets()
        start_base = ct._DATE_BASE + tried[:, None]
        x = (start_base + ns[at][None, :]).astype(np.float64)
        x0 = (start_base + ns[left][None, :]).astype(np.float64)
        x1 = (start_base + ns[right][None, :]).astype(np.float64)
        y0, y1 = rpm[left], rpm[right]
        with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
            guess = (y1 - y0) / (x1 - x0) * (x - x0) + y0
        hits = (guess.view(np.int64) == rpm[at].view(np.int64)).sum(axis=1)
        tied = tried[hits == hits.max()]
        starts[lap] = ct._DATE_BASE + int(tied[0])
        lap_rows = np.arange(int(rows.starts[lap]), int(rows.ends[lap]))
        if tied.size > 1 and usable[lap_rows].all():
            ms = ms_all[lap_rows].astype(np.int64)
            car = anchors.mask[lap_rows]
            scores = [_tiebreak_hits(ct._DATE_BASE + int(k), lap_rows, ms, car) for k in tied]
            starts[lap] = ct._DATE_BASE + int(tied[int(np.argmax(scores))])
    return starts


def encode_groups(laps: dict[int, dict[str, Any]], patched: bool) -> dict[int, bytes]:
    groups: dict[int, dict[int, dict[str, Any]]] = {}
    for lap, tel in laps.items():
        groups.setdefault(columnar_chunk_first_lap(lap), {})[lap] = tel
    out = {}
    for first, group in sorted(groups.items()):
        if patched:
            order = sorted(group)
            _CURRENT.clear()
            for name in ("x", "y", "z", "distance"):
                parts = [group[n].get(name) for n in order]
                if all(isinstance(p, np.ndarray) and p.dtype == np.float64 for p in parts):
                    _CURRENT[name] = np.concatenate(parts)
            ct._find_lap_starts = find_lap_starts_tiebreak
        try:
            out[first] = ct.encode_driver_file(group)
        finally:
            ct._find_lap_starts = _ORIGINAL
    return out


def one_driver(job: tuple[str, int, str, str, str, bool]) -> dict[str, Any]:
    cache, year, gp, session, driver, verify = job
    bodies = base.cache_laps(cache, year, gp, session, driver)
    laps = {n: decode_telemetry_payload(b)["tel"] for n, b in bodies.items()}
    t0 = time.perf_counter()
    plain = encode_groups(laps, False)
    t1 = time.perf_counter()
    fixed = encode_groups(laps, True)
    t2 = time.perf_counter()
    if verify:
        from encode_driver_telemetry import verify_file

        for first, blob in fixed.items():
            group = {n: t for n, t in laps.items() if columnar_chunk_first_lap(n) == first}
            verify_file(driver, blob, group)
    return {
        "driver": driver,
        "laps": len(laps),
        "plain": sum(map(len, plain.values())),
        "fixed": sum(map(len, fixed.values())),
        "plain_s": t1 - t0,
        "fixed_s": t2 - t1,
        "changed_files": sum(plain[f] != fixed[f] for f in plain),
        "files": len(plain),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache", required=True)
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--gp", default="Bahrain Grand Prix")
    parser.add_argument("--session", default="Race")
    parser.add_argument("--drivers", type=int, default=20)
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--procs", type=int, default=2)
    args = parser.parse_args()
    drivers = base.cache_drivers(args.cache, args.year, args.gp, args.session)[: args.drivers]
    jobs = [(args.cache, args.year, args.gp, args.session, d, args.verify) for d in drivers]
    with ProcessPoolExecutor(args.procs) as pool:
        results = list(pool.map(one_driver, jobs))
    for r in results:
        print(
            f"  {r['driver']}: {r['laps']} laps, {r['files']} files ({r['changed_files']} changed) "
            f"{r['plain']} -> {r['fixed']} B ({(r['fixed'] / r['plain'] - 1) * 100:+.1f}%), "
            f"encode {r['plain_s']:.1f} -> {r['fixed_s']:.1f} s"
        )
    plain = sum(r["plain"] for r in results)
    fixed = sum(r["fixed"] for r in results)
    print(
        f"{args.year} {args.gp} {args.session}: {sum(r['laps'] for r in results)} laps, "
        f"{plain / 1e6:.3f} -> {fixed / 1e6:.3f} MB ({(fixed / plain - 1) * 100:+.2f}%), encode "
        f"{sum(r['plain_s'] for r in results):.1f} -> {sum(r['fixed_s'] for r in results):.1f} s CPU"
        f"{', verified' if args.verify else ''}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

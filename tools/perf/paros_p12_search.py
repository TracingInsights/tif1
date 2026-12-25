"""Paros P12: the two fixes of the ``x``/``y``/``z`` spline, exact shares and residual bytes.

What it does: for the sessions of ``paros_p12_spline.py`` (same data, same ``--work``), per lap whose two
neighbours are loaded, three schemes:

- ``v2``: today's encoder: the lap start (mod 512 ns) with the most ``interp`` hits of ``rpm``, the
  first of equal ones; the spline through the lap's position rows.
- ``v2s``: encoder-only fix, readable by every ``tel.v2`` decoder: among the starts with the most ``rpm``
  hits, the one with the most exact ``x``/``y``/``z`` spline rows (the start is stored in the file's
  ``dates`` buffer, so the decoders need no change).
- ``pad``: format change: the spline also takes the position row just before and just after the lap
  (fastf1's ``get_pos_data(pad=1)``), stored in the file as 2 x (ms offset from the lap start, x, y, z);
  the start chosen as in ``v2s`` with this spline. ``distance`` at the position rows (the ``integs`` spline
  through the car rows) also takes the car row before and after the lap (``get_car_data(pad=1)``), whose
  distance is ``speed / 3.6 * t`` before the lap (``t`` = offset in s, negative) and
  ``d_last + speed / 3.6 * (t - t_last)`` after it.

Options: ``--all-laps`` also scores the first and last loaded lap (pad rows only where a neighbour exists);
``--edges`` also scores the two edge rows of each lap; ``--points3`` makes the spline points the rows where
``x``, ``y`` and ``z`` are all whole; ``--decode-check`` runs the ``pad`` decoder prototype
(:func:`decode_check`: pad rows inserted as rows of the lap, the existing native ``tel_spline`` and its numpy
twin, round trip and timing).

It prints the exact share, the share within 4 ULP and the share more than 65,536 ULP off per scheme, and the
bytes of the residual buffers as ``tel.v2`` stores them (narrowed, byte-shuffled, zstd 19, one buffer per axis
and driver), plus the bytes of the pad points for ``pad``. Only the IEEE operations of the codec are used
(its ``_spline_lap``, ``_interp_predict``); the pad points need no other arithmetic.

How to run (sandbox, tree root)::

    $PY tools/perf/paros_p12_search.py --cache $R/cache/warm --work $C/out/p12 [--only 2025] [--drivers 2]

Pitfalls: the pad rows' offsets come from the rebuilt session timeline (the end of lap n is taken as the
start of lap n+1); a lap whose start differs from the previous lap's end by some milliseconds gets a pad row
at a slightly wrong offset, which costs exact rows near its edges only. 16 start candidates per lap (one per
run of offsets that round every date alike, ``_date_offsets``).
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))

import paros_p12_spline as base

from tif1.core_utils import columnar_telemetry as ct
from tif1.core_utils.json_utils import decode_telemetry_payload

SCHEMES = ("v2", "v2s", "pad")
OPTIONS = {"points3": False, "edges": False}


def lap_choices(drv: base.Driver, i: int) -> dict[str, Any]:
    """Per scheme: the chosen start, the predictions of x/y/z at the lap's targets."""
    sl = drv.lap_slice(i)
    idx = np.arange(sl.start, sl.stop)
    ms = drv.ms[idx]
    rows_pred, j0, j1 = ct._interp_rows(drv.anchors)
    mine = (rows_pred >= sl.start) & (rows_pred < sl.stop)
    at, left, right = rows_pred[mine] - sl.start, j0[mine] - sl.start, j1[mine] - sl.start
    rpm = drv.col["rpm"][idx]
    axes = {}
    whole3 = ct._whole(drv.col["x"]) & ct._whole(drv.col["y"]) & ct._whole(drv.col["z"])
    for axis in base.AXES:
        values = drv.col[axis]
        points = whole3 if OPTIONS["points3"] else ct._whole(values)
        allp = np.flatnonzero(points)
        sp = allp[np.argsort(drv.gint[allp], kind="stable")]
        before = sp[drv.gint[sp] < drv.gint[sl.start]][-1:]
        after = sp[drv.gint[sp] > drv.gint[sl.stop - 1]][:1]
        lp = np.flatnonzero(points[idx])
        inside = np.arange(idx.size) if OPTIONS["edges"] else np.arange(1, idx.size - 1)
        tgt = inside[~points[idx][inside]]
        pad_ms = (drv.gint[np.concatenate([before, after])] - drv.gint[sl.start]) // 1_000_000
        axes[axis] = (
            values[idx],
            lp,
            tgt,
            before.size,
            pad_ms,
            values[np.concatenate([before, after])],
        )

    def spline_hits(start: int, with_pad: bool) -> tuple[int, dict[str, np.ndarray]]:
        dates = (start + ms * 1_000_000).astype(np.float64)
        hits = 0
        preds = {}
        for axis, (vals, lp, tgt, nb, pad_ms, pad_vals) in axes.items():
            if with_pad:
                pd_ = (start + pad_ms * 1_000_000).astype(np.float64)
                xd = np.concatenate([pd_[:nb], dates[lp], pd_[nb:]])
                yd = np.concatenate([pad_vals[:nb], vals[lp], pad_vals[nb:]])
            else:
                xd, yd = dates[lp], vals[lp]
            p = ct._spline_lap(xd, yd, dates[tgt])
            preds[axis] = p
            hits += int((p.view(np.int64) == vals[tgt].view(np.int64)).sum())
        return hits, preds

    offsets = ct._date_offsets()
    rpm_hits = []
    for k in offsets.tolist():
        start = ct._DATE_BASE + k
        x = (start + ms[at] * 1_000_000).astype(np.float64)
        x0 = (start + ms[left] * 1_000_000).astype(np.float64)
        x1 = (start + ms[right] * 1_000_000).astype(np.float64)
        with np.errstate(all="ignore"):
            guess = (rpm[right] - rpm[left]) / (x1 - x0) * (x - x0) + rpm[left]
        rpm_hits.append(int((guess.view(np.int64) == rpm[at].view(np.int64)).sum()))
    best = max(rpm_hits)
    tied = [ct._DATE_BASE + k for k, h in zip(offsets.tolist(), rpm_hits, strict=True) if h == best]
    out: dict[str, Any] = {"tied": len(tied), "axes": axes, "ms": ms}
    out["v2"] = (tied[0], spline_hits(tied[0], False)[1])
    for name, with_pad in (("v2s", False), ("pad", True)):
        scored = [(spline_hits(s, with_pad), s) for s in tied]
        (_hits, preds), start = max(scored, key=lambda item: item[0][0])
        out[name] = (start, preds)
    # distance at the position rows: the codec's ``integs`` spline through the car rows
    # With ``pad`` it also takes fastf1's ``get_car_data(pad=1)`` rows: the car row before the lap, whose
    # distance is ``speed / 3.6 * t`` (``integrate_distance`` starts there, ``t`` < 0 in seconds from the
    # lap start), and the car row after it, ``d_last + speed / 3.6 * (t_after - t_last)``.
    car = drv.anchors.mask[idx]
    dist = drv.col["distance"][idx]
    speed = drv.col["speed"]
    dt = np.flatnonzero(~car)
    allc = np.flatnonzero(drv.anchors.mask)
    cb = allc[drv.gint[allc] < drv.gint[sl.start]][-1:]
    ca = allc[drv.gint[allc] > drv.gint[sl.stop - 1]][:1]
    cars = np.flatnonzero(car)
    pad_t, pad_d = [], []
    if cb.size and cars.size:
        t = float((drv.gint[cb[0]] - drv.gint[sl.start]) // 1_000_000) / 1000.0
        pad_t.append(t)
        pad_d.append(speed[cb[0]] / 3.6 * t)
    nb_car = len(pad_t)
    if ca.size and cars.size:
        t = float((drv.gint[ca[0]] - drv.gint[sl.start]) // 1_000_000) / 1000.0
        t_last = drv.col["time"][idx][cars[-1]]
        pad_t.append(t)
        pad_d.append(dist[cars[-1]] + speed[ca[0]] / 3.6 * (t - t_last))
    pad_ms = np.rint(np.asarray(pad_t) * 1000.0).astype(np.int64)
    dist_ulps = {}
    dist_zig = {}
    for name in SCHEMES:
        start = out[name][0]
        dates = (start + ms * 1_000_000).astype(np.float64)
        xd, yd = dates[car], dist[car]
        if name == "pad":
            pdates = (start + pad_ms * 1_000_000).astype(np.float64)
            xd = np.concatenate([pdates[:nb_car], xd, pdates[nb_car:]])
            yd = np.concatenate([np.asarray(pad_d[:nb_car]), yd, np.asarray(pad_d[nb_car:])])
        p = ct._spline_lap(xd, yd, dates[dt])
        dist_ulps[name] = base.ulps(dist[dt], p)
        dist_zig[name] = ct._residuals(dist[dt], p)
    out["dist"] = dist_ulps
    out["dist_zig"] = dist_zig
    return out


def decode_check(got_laps: list[dict[str, Any]]) -> dict[str, Any]:
    """Prototype decoder of ``pad``: rebuild x/y/z from start, pad rows, points and residuals.

    The pad rows are inserted as rows of each lap (the lap grows by one or two rows) and the existing
    spline (``tif1_native.tel_spline`` and its numpy twin) runs on the grown laps. Checks that both give the
    published bits back, and times the native call against the same call without the pad rows.
    """
    from tif1.core_utils import json_utils

    out: dict[str, Any] = {"ok": True}
    timings: dict[str, float] = {"pad": 0.0, "nopad": 0.0}
    for axis in base.AXES:
        grown: dict[str, list[Any]] = {
            "dates": [],
            "values": [],
            "points": [],
            "targets": [],
            "sizes": [],
        }
        plain: dict[str, list[Any]] = {
            "dates": [],
            "values": [],
            "points": [],
            "targets": [],
            "sizes": [],
        }
        actual, residual = [], []
        offset = offset_plain = 0
        for got in got_laps:
            start = got["pad"][0]
            vals, lp, tgt, nb, pad_ms, pad_vals = got["axes"][axis]
            n = vals.size
            ms = got["ms"]
            dates = (start + ms * 1_000_000).astype(np.float64)
            pdates = (start + pad_ms * 1_000_000).astype(np.float64)
            points = np.zeros(n, dtype=bool)
            points[lp] = True
            g_dates = np.concatenate([pdates[:nb], dates, pdates[nb:]])
            g_vals = np.concatenate([pad_vals[:nb], np.where(points, vals, 0.0), pad_vals[nb:]])
            g_points = np.concatenate([np.ones(nb, bool), points, np.ones(pad_ms.size - nb, bool)])
            grown["dates"].append(g_dates)
            grown["values"].append(g_vals)
            grown["points"].append(g_points)
            grown["targets"].append(offset + nb + tgt)
            grown["sizes"].append(g_dates.size)
            offset += g_dates.size
            plain["dates"].append(dates)
            plain["values"].append(np.where(points, vals, 0.0))
            plain["points"].append(points)
            plain["targets"].append(offset_plain + tgt)
            plain["sizes"].append(n)
            offset_plain += n
            actual.append(vals[tgt])
            residual.append(ct._residuals(vals[tgt], got["pad"][1][axis]))
        want = np.concatenate(actual)
        zig = np.concatenate(residual)

        def run(parts: dict[str, list[Any]]) -> np.ndarray:
            return ct._spline_predict(
                np.concatenate(parts["dates"]),
                np.concatenate(parts["values"]),
                np.concatenate(parts["points"]),
                np.concatenate(parts["targets"]).astype(np.int64),
                ct._Rows(parts["sizes"]),
            )

        native = run(grown)
        saved = json_utils.NATIVE_TEL_SPLINE
        json_utils.NATIVE_TEL_SPLINE = None
        try:
            twin = run(grown)
        finally:
            json_utils.NATIVE_TEL_SPLINE = saved
        same = native.view(np.int64).tolist() == twin.view(np.int64).tolist()
        back = ct._apply_residuals(native, zig)
        exact = back.view(np.int64).tolist() == want.view(np.int64).tolist()
        out[axis] = {"native_eq_numpy": same, "round_trip": exact}
        out["ok"] = out["ok"] and same and exact
        if saved is not None:
            for name, parts in (("pad", grown), ("nopad", plain)):
                best = float("inf")
                for _ in range(7):
                    t0 = time.perf_counter()
                    run(parts)
                    best = min(best, time.perf_counter() - t0)
                timings[name] += best
    out["native_ms"] = {k: round(v * 1e3, 3) for k, v in timings.items()}
    return out


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache")
    parser.add_argument("--work", required=True)
    parser.add_argument("--only")
    parser.add_argument("--drivers", type=int, default=2)
    parser.add_argument("--laps", default="3-14")
    parser.add_argument("--out")
    parser.add_argument("--all-laps", action="store_true", help="score the first and last lap too")
    parser.add_argument(
        "--points3", action="store_true", help="spline points: x, y and z all whole"
    )
    parser.add_argument(
        "--edges", action="store_true", help="score the two edge rows of each lap too"
    )
    parser.add_argument("--decode-check", action="store_true", help="run the pad decoder prototype")
    args = parser.parse_args()
    OPTIONS["points3"] = args.points3
    OPTIONS["edges"] = args.edges
    work = Path(args.work)
    lo, hi = (int(v) for v in args.laps.split("-"))
    laps = list(range(lo, hi + 1))
    results: dict[str, Any] = {}
    for key, (year, gp, session) in base.SESSIONS.items():
        if args.only and args.only not in key:
            continue
        if key == "2025bah" and args.cache:
            drivers = base.cache_drivers(args.cache, year, gp, session)[: args.drivers]
            bodies = {d: base.cache_laps(args.cache, year, gp, session, d) for d in drivers}
            bodies = {d: {n: b for n, b in v.items() if n in laps} for d, v in bodies.items()}
        else:
            drivers = base.cdn_drivers(work, year, gp, session)[: args.drivers]
            bodies = {d: base.cdn_laps(work, year, gp, session, d, laps) for d in drivers}
        ulps: dict[str, list[np.ndarray]] = {s: [] for s in SCHEMES}
        dist_u: dict[str, list[np.ndarray]] = {s: [] for s in SCHEMES}
        dist_z: dict[str, list[np.ndarray]] = {s: [] for s in SCHEMES}
        dist_bytes = dict.fromkeys(SCHEMES, 0)
        nbytes = dict.fromkeys(SCHEMES, 0)
        pad_bytes = 0
        laps_scored = 0
        ties = []
        for d in drivers:
            tels = {n: decode_telemetry_payload(b)["tel"] for n, b in bodies[d].items()}
            if len(tels) < 3:
                continue
            drv = base.Driver(tels)
            per_axis: dict[str, dict[str, list[np.ndarray]]] = {
                s: {a: [] for a in base.AXES} for s in SCHEMES
            }
            pads = []
            got_laps = []
            first, last = (0, len(drv.nums)) if args.all_laps else (1, len(drv.nums) - 1)
            for i in range(first, last):
                got = lap_choices(drv, i)
                got_laps.append(got)
                laps_scored += 1
                ties.append(got["tied"])
                for s in SCHEMES:
                    _start, preds = got[s]
                    for a in base.AXES:
                        vals, _lp, tgt, _nb, _pad_ms, _pad_vals = got["axes"][a]
                        z = ct._residuals(vals[tgt], preds[a])
                        per_axis[s][a].append(z)
                        ulps[s].append(base.ulps(vals[tgt], preds[a]))
                for s in SCHEMES:
                    dist_u[s].append(got["dist"][s])
                    dist_z[s].append(got["dist_zig"][s])
                a0 = got["axes"]["x"]
                pads.append(np.concatenate([a0[4], *(got["axes"][a][5] for a in base.AXES)]))
            for s in SCHEMES:
                z = np.concatenate(dist_z[s])
                dist_bytes[s] += len(
                    ct._zstd_compress_level(ct._shuffle(ct._narrow_unsigned(z)), 19)
                )
                dist_z[s] = []
                for a in base.AXES:
                    z = np.concatenate(per_axis[s][a])
                    nbytes[s] += len(
                        ct._zstd_compress_level(ct._shuffle(ct._narrow_unsigned(z)), 19)
                    )
            if args.decode_check:
                check = decode_check(got_laps)
                print(f"  {d}: pad decode prototype {check}")
            pad_arr = np.concatenate(pads).astype(np.int64)
            pad_bytes += len(ct._zstd_compress_level(ct._shuffle(ct._narrow(pad_arr)), 19))
        row: dict[str, Any] = {
            "laps": laps_scored,
            "ties_median": float(np.median(ties)) if ties else 0,
        }
        print(f"{key}: {laps_scored} laps, rpm-tied starts per lap median {row['ties_median']}")
        for s in SCHEMES:
            u = np.concatenate(ulps[s])
            extra = pad_bytes if s == "pad" else 0
            row[s] = {
                "exact": round(float((u == 0).mean()) * 100, 1),
                "le4": round(float((u <= 4).mean()) * 100, 1),
                "gt65536": round(float((u > 65536).mean()) * 100, 1),
                "res_bytes_per_lap": round(nbytes[s] / max(laps_scored, 1), 1),
                "pad_bytes_per_lap": round(extra / max(laps_scored, 1), 1),
            }
            du = np.concatenate(dist_u[s]) if dist_u[s] else np.zeros(0, np.int64)
            row[s]["distance_pos_rows_exact"] = (
                round(float((du == 0).mean()) * 100, 1) if du.size else None
            )
            row[s]["distance_spl_bytes_per_lap"] = round(dist_bytes[s] / max(laps_scored, 1), 1)
            r = row[s]
            print(
                f"  {s:4s} exact {r['exact']}% le4 {r['le4']}% >64K {r['gt65536']}%  "
                f"residual bytes per lap {r['res_bytes_per_lap']} (+{r['pad_bytes_per_lap']} pad points)  "
                f"distance at position rows exact {r['distance_pos_rows_exact']}% "
                f"({r['distance_spl_bytes_per_lap']} B per lap)"
            )
        results[key] = row
    if args.out:
        Path(args.out).write_text(json.dumps(results, indent=1), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())

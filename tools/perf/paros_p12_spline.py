"""Paros P12: where the ``tel.v2`` spline of ``x``/``y``/``z`` misses, and which point set fits.

What it does: reads consecutive laps of a few drivers (2025 Bahrain race from the warm cache, other
sessions from jsDelivr, kept in ``--work/raw``), rebuilds each driver's session timeline from the lap
JSON (a lap's ``time`` is relative to its start; the start of lap n+1 is the end edge of lap n), and
predicts ``x``/``y``/``z`` at the car rows with several point sets:

- ``lap``: the lap's own position rows (what ``tel.v2`` does);
- ``pad``: the lap's position rows plus the position row just before and just after the lap (fastf1's
  ``get_pos_data(pad=1)``), taken from the neighbouring laps;
- ``session``: every position row of the loaded laps (one spline per driver);
- ``scipy_pad``: scipy's ``make_interp_spline(k=2)`` on the ``pad`` points (if scipy is importable).

It prints, per session and hypothesis, the share of exact rows, of rows within 4 ULP and of rows more than
65,536 ULP off, for all targets and for the targets far from the lap edges. Only laps whose two
neighbours are loaded are scored.

How to run (sandbox, tree root)::

    $PY tools/perf/paros_p12_spline.py --cache $R/cache/warm --work $C/out/p12 [--only 2025bah] [--detail]

``--per-lap`` prints one line per scored lap (``x``): exact shares, the encoder's start and the timeline's.

Pitfalls: the ``pad`` and ``session`` timeline is anchored on the first loaded lap's start as the encoder
chose it (mod 512 ns from ``rpm``); when that start is mis-picked, ``pad`` and ``session`` fail for the whole
driver (``paros_p12_search.py`` chooses the start per lap instead). ``base ok`` says whether the encoder's
starts agree mod 512 along the timeline. jsDelivr: at most 8 requests at a time, only the laps named here.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import gzip
import json
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote

import numpy as np

from tif1.core_utils import columnar_telemetry as ct
from tif1.core_utils.json_utils import decode_telemetry_payload

CDN = "https://cdn.jsdelivr.net/gh/TracingInsights/{year}@main/{gp}/{session}/{path}"
SESSIONS: dict[str, tuple[int, str, str]] = {
    "2019bah": (2019, "Bahrain Grand Prix", "Race"),
    "2021esp": (2021, "Spanish Grand Prix", "Race"),
    "2022bah": (2022, "Bahrain Grand Prix", "Race"),
    "2025bah": (2025, "Bahrain Grand Prix", "Race"),
    "2026aus": (2026, "Australian Grand Prix", "Race"),
}
AXES = ("x", "y", "z")
FAR = 20  # targets at least this many position rows from either lap edge are "inner"


def fetch(url: str) -> bytes | None:
    """Body of ``url`` (gzip accepted), ``None`` for a 404 or repeated failures."""
    request = urllib.request.Request(url, headers={"Accept-Encoding": "gzip"})
    for attempt in range(5):
        try:
            with urllib.request.urlopen(request, timeout=40) as response:
                body = response.read()
                if response.headers.get("Content-Encoding") == "gzip":
                    body = gzip.decompress(body)
                return body
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
        except OSError:
            pass
        time.sleep(0.5 * 2**attempt)
    return None


def cache_laps(cache: str, year: int, gp: str, session: str, driver: str) -> dict[int, bytes]:
    """Lap number -> lap JSON from the warm cache's payload tier."""
    from tif1.cache import _decode_sqlite_value

    conn = sqlite3.connect(f"file:{Path(cache) / 'cache.sqlite'}?mode=ro", uri=True)
    out: dict[int, bytes] = {}
    for g, lap, data in conn.execute(
        "SELECT gp, lap, data FROM telemetry_cache WHERE year = ? AND session = ? AND driver = ?",
        (year, session, driver),
    ):
        if unquote(g) != gp:
            continue
        raw = _decode_sqlite_value(data)
        raw = raw if isinstance(raw, bytes) else raw.encode()
        out[int(lap)] = b'{"tel":' + raw + b"}"
    conn.close()
    return out


def cache_drivers(cache: str, year: int, gp: str, session: str) -> list[str]:
    """Drivers with lap payloads in the warm cache."""
    conn = sqlite3.connect(f"file:{Path(cache) / 'cache.sqlite'}?mode=ro", uri=True)
    rows = conn.execute(
        "SELECT DISTINCT gp, driver FROM telemetry_cache WHERE year = ? AND session = ?",
        (year, session),
    ).fetchall()
    conn.close()
    return sorted(d for g, d in rows if unquote(g) == gp)


def cdn_laps(
    work: Path, year: int, gp: str, session: str, driver: str, laps: list[int]
) -> dict[int, bytes]:
    """Lap number -> lap JSON from jsDelivr, kept under ``work/raw``."""
    folder = work / "raw" / f"{year}_{gp}_{session}".replace(" ", "-") / driver
    folder.mkdir(parents=True, exist_ok=True)
    missing = [n for n in laps if not (folder / f"{n}.json").exists()]

    def one(n: int) -> tuple[int, bytes | None]:
        path = f"{driver}/{n}_tel.json"
        return n, fetch(CDN.format(year=year, gp=quote(gp), session=quote(session), path=path))

    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        for n, body in pool.map(one, missing):
            (folder / f"{n}.json").write_bytes(body or b"")
    out = {}
    for n in laps:
        body = (folder / f"{n}.json").read_bytes()
        if body:
            out[n] = body
    return out


def cdn_drivers(work: Path, year: int, gp: str, session: str) -> list[str]:
    """The session's driver codes from its ``drivers.json``."""
    path = work / "raw" / f"{year}_{gp}_{session}_drivers.json".replace(" ", "-")
    if not path.exists():
        body = fetch(
            CDN.format(year=year, gp=quote(gp), session=quote(session), path="drivers.json")
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body or b"{}")
    return [row["driver"] for row in json.loads(path.read_bytes()).get("drivers", [])]


def ulps(actual: np.ndarray, predicted: np.ndarray) -> np.ndarray:
    """Distance in ULPs between two float64 arrays."""
    return np.abs(ct._ordered(actual) - ct._ordered(predicted))


class Driver:
    """One driver's consecutive laps on one timeline."""

    def __init__(self, laps: dict[int, dict[str, Any]]) -> None:
        best: list[int] = []
        run: list[int] = []
        for n in sorted(laps):
            run = [*run, n] if run and n == run[-1] + 1 else [n]
            if len(run) > len(best):
                best = run
        self.nums = best
        tels = [laps[n] for n in best]
        self.sizes = [int(np.asarray(t["time"]).size) for t in tels]
        self.rows = ct._Rows(self.sizes)
        keys = ("time", "rpm", "speed", "throttle", "distance", *AXES)
        col = {k: np.concatenate([np.asarray(t[k], dtype=np.float64) for t in tels]) for k in keys}
        self.col = col
        mask = np.ones(self.rows.total, dtype=bool)
        for k in ct._ANCHOR_CHANNELS:
            mask &= ct._whole(col[k])
        mask = ct._drop_false_car_rows(mask, col["time"], col["speed"], col["distance"], self.rows)
        self.anchors = ct._Anchors(mask, self.rows)
        self.starts = ct._find_lap_starts(col["time"], col["rpm"], self.anchors, self.rows)
        self.dates = ct._row_dates(col["time"], self.starts, self.rows)
        ms = np.rint(col["time"] * 1000.0).astype(np.int64)
        self.ms = ms
        ends = ms[self.rows.ends - 1]  # the end edge of each lap
        cum = np.concatenate([[0], np.cumsum(ends)[:-1]])
        base = self.starts - cum * 1_000_000
        self.base_ok = bool(np.all((base - base[0]) % 512 == 0))
        self.gint = base[0] + (np.repeat(cum, self.sizes) + ms) * 1_000_000
        self.gdates = self.gint.astype(np.float64)

    def lap_slice(self, i: int) -> slice:
        return slice(int(self.rows.starts[i]), int(self.rows.ends[i]))


def report(label: str, acc: dict[str, list[np.ndarray]]) -> dict[str, Any]:
    """Print and return the shares per hypothesis."""
    out = {}
    for name, parts in acc.items():
        a = np.concatenate(parts, axis=1)
        u, inner = a[0], a[1].astype(bool)
        row = {}
        for part, sel in (("all", np.ones(u.size, bool)), ("inner", inner), ("edge", ~inner)):
            v = u[sel]
            if v.size == 0:
                continue
            row[part] = {
                "n": int(v.size),
                "exact": round(float((v == 0).mean()) * 100, 1),
                "le4": round(float((v <= 4).mean()) * 100, 1),
                "gt65536": round(float((v > 65536).mean()) * 100, 1),
            }
        out[name] = row
        text = "  ".join(
            f"{p}: n={r['n']} exact={r['exact']}% le4={r['le4']}% >64K={r['gt65536']}%"
            for p, r in row.items()
        )
        print(f"  {label:12s} {name:10s} {text}")
    return out


def analyse(
    drv: Driver, detail: bool, use_scipy: bool, per_lap: bool = False
) -> dict[str, dict[str, list[np.ndarray]]]:
    """Score every hypothesis on the laps that have both neighbours."""
    accs: dict[str, dict[str, list[np.ndarray]]] = {a: {} for a in AXES}

    def score(axis: str, name: str, u: np.ndarray, inner: np.ndarray) -> None:
        accs[axis].setdefault(name, []).append(np.stack([u, inner.astype(np.int64)]))

    for axis in AXES:
        values = drv.col[axis]
        points = ct._whole(values)
        allp = np.flatnonzero(points)
        sp = allp[np.argsort(drv.gint[allp], kind="stable")]
        sp = sp[np.concatenate([[True], np.diff(drv.gint[sp]) > 0])]
        for i in range(1, len(drv.nums) - 1):
            sl = drv.lap_slice(i)
            idx = np.arange(sl.start, sl.stop)
            inside = idx[1:-1]
            tgt = inside[~points[inside]]  # not the two edge rows
            if tgt.size == 0:
                continue
            lp = idx[points[idx]]
            rank = np.searchsorted(lp, tgt)
            inner = (rank >= FAR) & (lp.size - rank >= FAR)
            actual = values[tgt]
            pred = ct._spline_lap(drv.dates[lp], values[lp], drv.dates[tgt])
            score(axis, "lap", ulps(actual, pred), inner)
            before = sp[drv.gint[sp] < drv.gint[sl.start]]
            after = sp[drv.gint[sp] > drv.gint[sl.stop - 1]]
            pp = np.concatenate([before[-1:], lp, after[:1]])
            pred_pad = ct._spline_lap(drv.gdates[pp], values[pp], drv.gdates[tgt])
            score(axis, "pad", ulps(actual, pred_pad), inner)
            pred_s = ct._spline_lap(drv.gdates[sp], values[sp], drv.gdates[tgt])
            score(axis, "session", ulps(actual, pred_s), inner)
            if per_lap and axis == "x":
                u0, u1 = ulps(actual, pred), ulps(actual, pred_pad)
                tt = drv.col["time"][idx] * 1000.0
                print(
                    f"    lap {drv.nums[i]:3d} n {tgt.size:4d} lap {float((u0 == 0).mean()):.2f} "
                    f"pad {float((u1 == 0).mean()):.2f} far {float((u1 > 65536).mean()):.2f} "
                    f"start%512 {int(drv.starts[i] % 512):3d} global%512 "
                    f"{int((drv.gint[sl.start]) % 512):3d} ms-whole {bool(np.all(tt == np.rint(tt)))} "
                    f"max|abs| {float(np.max(np.abs(actual - pred_pad))):.2e}"
                )
            if use_scipy:
                from scipy.interpolate import make_interp_spline

                spl = make_interp_spline(drv.gdates[pp], values[pp], k=2)
                score(axis, "scipy_pad", ulps(actual, spl(drv.gdates[tgt])), inner)
            if detail and axis == "x" and i == 1:
                u = ulps(actual, pred_pad)
                print(f"    detail lap {drv.nums[i]}: {tgt.size} targets, {lp.size} points")
                gp = drv.gint[pp]
                for t, uu, pv in list(zip(tgt, u, pred_pad, strict=True))[:300]:
                    k = int(np.searchsorted(gp, drv.gint[t]))
                    g0 = (drv.gint[t] - gp[k - 1]) // 1_000_000 if k > 0 else -1
                    g1 = (gp[k] - drv.gint[t]) // 1_000_000 if k < pp.size else -1
                    print(
                        f"      row {t - sl.start:4d} ms {drv.ms[t]:7d} ulp {int(uu):>14d} "
                        f"abs {abs(values[t] - pv):.3e} gap-/+ {g0}/{g1} k {k}"
                    )
    return accs


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache")
    parser.add_argument("--work", required=True)
    parser.add_argument("--only")
    parser.add_argument("--drivers", type=int, default=2)
    parser.add_argument("--laps", default="3-14")
    parser.add_argument("--detail", action="store_true")
    parser.add_argument("--per-lap", action="store_true", help="one line per scored lap (x)")
    parser.add_argument("--out")
    args = parser.parse_args()
    work = Path(args.work)
    lo, hi = (int(v) for v in args.laps.split("-"))
    laps = list(range(lo, hi + 1))
    try:
        import scipy  # noqa: F401

        use_scipy = True
    except ImportError:
        use_scipy = False
    print(f"scipy: {use_scipy}  native spline: {ct._json_utils.NATIVE_TEL_SPLINE is not None}")
    results: dict[str, Any] = {}
    for key, (year, gp, session) in SESSIONS.items():
        if args.only and args.only not in key:
            continue
        if key == "2025bah" and args.cache:
            drivers = cache_drivers(args.cache, year, gp, session)[: args.drivers]
            bodies = {d: cache_laps(args.cache, year, gp, session, d) for d in drivers}
            bodies = {d: {n: b for n, b in v.items() if n in laps} for d, v in bodies.items()}
        else:
            drivers = cdn_drivers(work, year, gp, session)[: args.drivers]
            bodies = {d: cdn_laps(work, year, gp, session, d, laps) for d in drivers}
        print(f"{key}: {year} {gp} {session} drivers {drivers}")
        total: dict[str, dict[str, list[np.ndarray]]] = {a: {} for a in AXES}
        for d in drivers:
            tels = {n: decode_telemetry_payload(b)["tel"] for n, b in bodies[d].items()}
            if len(tels) < 3:
                print(f"  {d}: only {len(tels)} laps")
                continue
            drv = Driver(tels)
            print(f"  {d}: laps {drv.nums[0]}-{drv.nums[-1]} base ok {drv.base_ok}")
            accs = analyse(drv, args.detail and d == drivers[0], use_scipy, args.per_lap)
            for a in AXES:
                for name, parts in accs[a].items():
                    total[a].setdefault(name, []).extend(parts)
        results[key] = {a: report(f"{key} {a}", total[a]) for a in AXES}
    if args.out:
        Path(args.out).write_text(json.dumps(results, indent=1), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())

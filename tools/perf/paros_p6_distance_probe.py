"""Paros P6: why the ``distance`` prediction of ``tel.v3`` fits 2026 laps worse than 2025 laps.

What it does: downloads a few laps of public sessions from jsDelivr (memory only), builds the
car rows (``anchors``) as the codec does, and for the car rows compares ``distance[i] -
distance[j]`` (``j`` the previous car row) with candidate increments:

- ``right``: ``speed[i] / 3.6 * (time[i] - time[j])``, the codec's ``integ``;
- ``left``: ``speed[j] / 3.6 * dt``; ``trap``: ``(speed[i] + speed[j]) / 2 / 3.6 * dt``;
- ``all``: the same as ``right`` over every row (car and position rows).

It prints the share of rows the codec's prediction hits exactly, within 4 ULP, the share of
rows where ``speed`` is NaN, the residual of the spline rows (position rows), and the
largest misses with their neighbourhood.

How to run (on the sandbox, from the tree's root)::

    python tools/perf/paros_p6_distance_probe.py

Pitfalls: it reads the codec's private helpers (``_Anchors``, ``_integ_increments``,
``_spline_predict``), so it follows their current definition.
"""

from __future__ import annotations

import gzip
import json
import urllib.request
from urllib.parse import quote

import numpy as np

from tif1.core_utils import columnar_telemetry as ct

CASES = [
    (2025, "Bahrain Grand Prix", "Race", "ANT", (3, 4, 20)),
    (2026, "Australian Grand Prix", "Race", "BEA", (3, 4, 20)),
    (2026, "Chinese Grand Prix", "Sprint", "BEA", (3, 4, 10)),
    (2026, "Abu Dhabi Grand Prix", "Race", "NOR", (3, 4, 20)),
]


def lap(year: int, gp: str, session: str, driver: str, number: int) -> dict:
    url = (
        f"https://cdn.jsdelivr.net/gh/TracingInsights/{year}@main/{quote(gp)}/{quote(session)}/"
        f"{driver}/{number}_tel.json"
    )
    request = urllib.request.Request(url, headers={"Accept-Encoding": "gzip"})
    with urllib.request.urlopen(request, timeout=40) as response:
        body = response.read()
        if response.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
    tel = json.loads(body)["tel"]
    return {
        k: np.asarray([np.nan if v in (None, "None") else v for v in tel[k]], dtype=float)
        for k in ("time", "rpm", "speed", "throttle", "distance")
    }


def ulps(a: np.ndarray, b: np.ndarray) -> np.ndarray:
    return np.abs(ct._ordered(a).astype(np.int64) - ct._ordered(b).astype(np.int64))


def main() -> None:
    for year, gp, session, driver, numbers in CASES:
        for number in numbers:
            try:
                t = lap(year, gp, session, driver, number)
            except Exception as e:
                print(year, gp, session, driver, number, "fetch failed", e)
                continue
            n = t["time"].size
            rows = ct._Rows([n])
            mask = np.ones(n, dtype=bool)
            for name in ("rpm", "speed", "throttle"):
                mask &= ct._whole(t[name])
            anchors = ct._Anchors(mask, rows)
            idx, prev, inc = ct._integ_increments(t["speed"], t["time"], anchors)
            d = t["distance"]
            actual = d[idx]
            right = d[prev] + inc
            dt = t["time"][idx] - t["time"][prev]
            left = d[prev] + t["speed"][prev] / 3.6 * dt
            trap = d[prev] + (t["speed"][idx] + t["speed"][prev]) / 2 / 3.6 * dt
            every = d[:-1] + t["speed"][1:] / 3.6 * np.diff(t["time"])
            out = {}
            for name, guess, want in (
                ("right", right, actual),
                ("left", left, actual),
                ("trap", trap, actual),
                ("all", every, d[1:]),
            ):
                u = ulps(want, guess)
                out[name] = f"{np.mean(u == 0):.0%}/{np.mean(u <= 4):.0%}"
            starts = np.full(1, ct._DATE_BASE, dtype=np.int64)
            dates = ct._row_dates(t["time"], starts, rows)
            targets = np.flatnonzero(~mask)
            spline = ct._spline_predict(dates, d, mask, targets, rows)
            us = ulps(d[targets], spline)
            nan_speed = np.isnan(t["speed"]).mean()
            dup_time = np.mean(np.diff(t["time"]) <= 0)
            print(
                f"{year} {gp} {session} {driver} lap {number}: rows {n}, car {mask.mean():.0%}, "
                f"speed NaN {nan_speed:.1%}, time not rising {dup_time:.1%}, integ exact/<=4ulp {out}, "
                f"spline rows exact {np.mean(us == 0):.0%} <=4ulp {np.mean(us <= 4):.0%} "
                f"(dates without the lap's start date)"
            )
            u = ulps(actual, right)
            for k in np.argsort(u)[::-1][:3]:
                i, j = idx[k], prev[k]
                print(
                    f"    miss {u[k]} ulp at row {i} (prev car row {j}): t {t['time'][j]}..{t['time'][i]} "
                    f"speed {t['speed'][j]}..{t['speed'][i]} d {d[j]!r} -> {d[i]!r}, pred {right[k]!r}, "
                    f"rows between {i - j - 1}, d between {d[j + 1 : i].tolist()[:4]}"
                )


if __name__ == "__main__":
    main()

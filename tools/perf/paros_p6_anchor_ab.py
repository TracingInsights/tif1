"""Paros P6: ``tel.v3`` files with and without the false car-row filter of the encoder.

What it does: for one or more drivers of each session of the P6 sample
(``paros_p6_survey.SAMPLE``), downloads the lap JSON from jsDelivr (memory
only), encodes the driver twice (control: the car-row mask as before, the
filter ``columnar_telemetry._drop_false_car_rows`` replaced by the identity;
candidate: the tree's encoder), verifies the candidate files with
``tools/data/encode_driver_telemetry.py``'s checks (three decoders, every lap
bit for bit, pandas and polars frames), and prints the bytes of both, per
session and in all.

How to run (on the sandbox, from the tree's root; needs ``tif1-native`` with the
``tel_*`` kernels)::

    python tools/perf/paros_p6_anchor_ab.py --drivers 1 --out .agents/perf-paros/P6_anchor_ab.json

Pitfalls: the drivers are the middle ones of ``drivers.json`` (a different
pick from the survey's, on purpose); a session whose folder does not exist is
skipped. Downloads go through the survey's ``fetch`` (403 retried).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import sys
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "data"))

import paros_p6_survey as survey


def one_driver(job: tuple[int, str, str, str, list[int]]) -> dict[str, Any]:
    import encode_driver_telemetry as tool

    from tif1.core_utils import columnar_telemetry as ct

    year, gp, session, driver, laps = job
    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        got = list(
            pool.map(
                lambda lap: survey.fetch(
                    survey.session_url(year, gp, session, f"{driver}/{lap}_tel.json")
                ),
                laps,
            )
        )
    tels = {}
    wire = 0
    for lap, (status, size, body) in zip(laps, got, strict=True):
        if status == 200:
            tels[lap] = tool._tel_of(body)
            wire += size
    out: dict[str, Any] = {"session": f"{year} {gp} {session}", "driver": driver, "laps": len(tels)}
    if not tels:
        return out
    real = ct._drop_false_car_rows
    try:
        ct._drop_false_car_rows = lambda mask, *_args: mask
        t0 = time.process_time()
        control = ct.encode_driver_files(tels)
        out["control_cpu_s"] = round(time.process_time() - t0, 3)
    finally:
        ct._drop_false_car_rows = real
    t0 = time.process_time()
    candidate = ct.encode_driver_files(tels)
    out["candidate_cpu_s"] = round(time.process_time() - t0, 3)
    out["wire"] = wire
    out["control"] = sum(len(b) for b in control.values())
    out["candidate"] = sum(len(b) for b in candidate.values())
    out["distance"] = []
    for blobs in (control, candidate):
        info = [survey.analyse_file(b) for b in blobs.values()]
        res = sum(f["columns"]["distance"].get("res", 0) for f in info)
        zero = sum(f["columns"]["distance"].get("res_zero", 0) for f in info)
        out["distance"].append(
            {
                "bytes": sum(f["columns"]["distance"]["bytes"] for f in info),
                "zero": round(zero / res, 3) if res else None,
                "car_rows": sum(f["anchors"] or 0 for f in info),
            }
        )
    try:
        for blob in candidate.values():
            laps = tool.file_laps(blob) or []
            tool.verify_file(driver, blob, {lap: tels[lap] for lap in laps})
        out["verified"] = True
    except AssertionError as e:
        out["verified"] = f"{e}"[:300]
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--drivers", type=int, default=1)
    parser.add_argument("--out", required=True)
    parser.add_argument("--only")
    args = parser.parse_args()
    jobs = []
    for year, gp, sessions, _count, _why in survey.SAMPLE:
        if args.only and args.only not in f"{year} {gp} {sessions[0]}":
            continue
        for session in sessions:
            status, _wire, body = survey.fetch(
                survey.session_url(year, gp, session, "drivers.json")
            )
            if status == 200:
                break
        else:
            continue
        drivers = [row.get("driver") for row in json.loads(body).get("drivers", [])]
        status, _wire, body = survey.fetch(
            survey.session_url(year, gp, session, "session_laptimes.json")
        )
        laps: dict[str, list[int]] = {}
        if status == 200:
            payload = json.loads(body)
            codes = payload.get("source_driver") or payload.get("drv") or []
            for code, lap in zip(codes, payload.get("lap", []), strict=False):
                if isinstance(lap, int | float) and lap == lap:  # noqa: PLR0124 - NaN test
                    laps.setdefault(str(code), []).append(int(lap))
        else:
            for driver in drivers:
                status, _wire, body = survey.fetch(
                    survey.session_url(year, gp, session, f"{driver}/laptimes.json")
                )
                if status == 200:
                    values = json.loads(body).get("lap", [])
                    laps[driver] = [int(v) for v in values if isinstance(v, int | float) and v == v]  # noqa: PLR0124
        with_laps = [d for d in drivers if len(laps.get(d, [])) > 1]
        middle = len(with_laps) // 2
        jobs.extend(
            (year, gp, session, driver, sorted(set(laps[driver])))
            for driver in with_laps[middle : middle + args.drivers]
        )
    results = []
    with concurrent.futures.ProcessPoolExecutor(2) as pool:
        for result in pool.map(one_driver, jobs):
            results.append(result)
            if "control" in result:
                c, n = result["control"], result["candidate"]
                dc, dn = result["distance"]
                print(
                    f"{result['session']} {result['driver']}: {result['laps']} laps, "
                    f"{c / 1e3:.0f} -> {n / 1e3:.0f} KB ({n / c - 1:+.1%}), distance "
                    f"{dc['bytes'] / 1e3:.1f} -> {dn['bytes'] / 1e3:.1f} KB, exact {dc['zero']} -> "
                    f"{dn['zero']}, car rows {dc['car_rows']} -> {dn['car_rows']}, "
                    f"encode {result['control_cpu_s']} -> {result['candidate_cpu_s']} s, "
                    f"verified {result['verified']}",
                    flush=True,
                )
    done = [r for r in results if "control" in r]
    control = sum(r["control"] for r in done)
    candidate = sum(r["candidate"] for r in done)
    print(
        f"all: {len(done)} drivers, {control / 1e6:.2f} -> {candidate / 1e6:.2f} MB "
        f"({candidate / control - 1:+.2%}), gzip JSON {sum(r['wire'] for r in done) / 1e6:.1f} MB, "
        f"verified {sum(r['verified'] is True for r in done)}/{len(done)}"
    )
    Path(args.out).write_text(json.dumps(results), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

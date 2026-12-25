"""Paros P1: time and fingerprint the pandas frames that a telemetry wave builds from lap payloads.

    python tools/perf/paros_p1_frames.py --control-src $R/control/src --candidate-src src --reps 5

Each run is a fresh interpreter (control and candidate alternate) on the cache in `TIF1_CACHE_DIR`,
offline. The child reads every lap payload of the session from the payload tier (the arrays of the
native decoder, the same mapping a `tel.v3` file decodes to), then calls
`Session._frames_from_payloads` twice: the first call of a process pays the one-time probes, the
second is the steady cost. Nothing is written to the cache.

It prints the medians, the pairs the candidate won, the peak memory, and whether both trees give the
same frames. The fingerprint of a frame covers its class, columns, dtypes, index, the session and
driver attributes, every block (class, value class, positions, dtype, bytes; text columns as lists
and their number of chunks) and the frame-tier row that the cache writer would store per driver.
`--isolation` also edits one lap in the child and checks that no other lap and no payload changed.
`--laps N` builds only the first N laps of `--driver` (a small wave; 0: every lap of the session).
`rss_mb` is the peak after the first build (the second build's frames are not in it).

Pitfalls: needs a cache that holds the lap payloads of the session (`$R/cache/warm`); the payload
tier is read with the native decoder, so `tif1-native` must be installed, else the payloads are
lists and neither tree takes the array path. Peak memory is the child's `ru_maxrss` (the payloads
are in it too): compare the arms, not the absolute value.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import resource
import statistics
import subprocess
import sys
import time
from pathlib import Path

YEAR, GP = 2025, "Bahrain Grand Prix"


def _block_bytes(digest, block) -> None:
    import numpy as np

    values = block.values
    digest.update(
        repr(
            (
                type(block).__name__,
                type(values).__name__,
                [int(i) for i in block.mgr_locs.as_array],
                str(values.dtype),
                tuple(values.shape),
                bool(getattr(getattr(values, "flags", None), "writeable", True)),
            )
        ).encode()
    )
    chunked = getattr(values, "_pa_array", None)
    if chunked is not None:
        digest.update(repr((chunked.num_chunks, str(chunked.type), chunked.to_pylist())).encode())
        return
    data = getattr(values, "_data", None)
    mask = getattr(values, "_mask", None)
    if data is not None and mask is not None:
        digest.update(np.ascontiguousarray(data).tobytes())
        digest.update(np.ascontiguousarray(mask).tobytes())
        return
    array = np.asarray(getattr(values, "_ndarray", values))
    if array.dtype == object:
        digest.update(repr(array.tolist()).encode())
    else:
        digest.update(np.ascontiguousarray(array).tobytes())


def _fingerprint(session, frames: dict) -> tuple[str, str]:
    """``(frames, frame-tier rows)`` digests."""
    from tif1.core_utils.frame_codec import encode_driver_row

    digest = hashlib.sha256()
    by_driver: dict[str, list] = {}
    for key in sorted(frames):
        frame = frames[key]
        index = frame.index
        digest.update(
            repr(
                (
                    key,
                    type(frame).__name__,
                    frame.columns.tolist(),
                    str(frame.columns.dtype),
                    [str(d) for d in frame.dtypes],
                    type(index).__name__,
                    (index.start, index.stop, index.step),
                    frame.session is session,
                    frame.driver,
                    sorted(vars(frame)),
                )
            ).encode()
        )
        for block in frame._mgr.blocks:
            _block_bytes(digest, block)
        by_driver.setdefault(key[0], []).append((key[1], frame))
    rows = hashlib.sha256()
    raw = hashlib.sha256()
    for driver in sorted(by_driver):
        prefix, content, unsupported = encode_driver_row(by_driver[driver])
        rows.update(repr((driver, len(unsupported))).encode())
        rows.update(_row_meaning(prefix, content))
        raw.update(bytes(prefix or b"") + (bytes(content) if content is not None else b"none"))
    return digest.hexdigest(), rows.hexdigest(), raw.hexdigest()


def _row_meaning(prefix: bytes | None, content) -> bytes:
    """What a frame-tier row says: the widened blob's header (as objects) and its body.

    The row's bytes also depend on which equal objects the pickled header shares (pickle
    writes a repeated object once), so two equal rows may differ byte for byte.
    """
    from tif1.core_utils import frame_narrow
    from tif1.core_utils.frame_codec import _driver_header

    if content is None:
        return b"none"
    blob = bytearray(content)
    if prefix:
        plan, _ = frame_narrow.split_row(bytes(prefix))
        blob.extend(b"\0" * (plan[0] - len(blob)))
        frame_narrow.expand(plan, blob)
    header, start = _driver_header(memoryview(blob))
    return repr(header).encode() + bytes(blob[start:])


def _isolated(session, tels, frames) -> bool:
    """An edit of one lap reaches no other lap and no payload."""
    import numpy as np

    def state():
        digest = hashlib.sha256()
        for key in sorted(frames):
            if key != victim:
                for block in frames[key]._mgr.blocks:
                    _block_bytes(digest, block)
        for _driver, _lap, payload in tels:
            for values in payload.values():
                if isinstance(values, np.ndarray):
                    digest.update(values.tobytes())
                elif hasattr(values, "codes"):
                    digest.update(np.asarray(values.codes).tobytes())
        return digest.hexdigest()

    keys = sorted(frames)
    victim = keys[len(keys) // 2]
    before = state()
    frame = frames[victim]
    for block in frame._mgr.blocks:
        values = block.values
        data = getattr(values, "_data", None)
        if data is not None:
            data[...] = 99
            values._mask[...] = True
            continue
        if getattr(values, "_pa_array", None) is not None:
            continue
        array = np.asarray(getattr(values, "_ndarray", values))
        if array.dtype == object:
            array[...] = "edited"
        elif array.dtype == bool:
            array[...] = ~array
        else:
            array.view("int64")[...] = 7
    return before == state()


def _concat_ms(tels: list) -> float:
    """Time of joining every channel of each driver once (a driver-wide decoder output saves it)."""
    import numpy as np

    by_driver: dict[str, list[dict]] = {}
    for driver, _lap, payload in tels:
        by_driver.setdefault(driver, []).append(payload)
    t0 = time.perf_counter()
    for payloads in by_driver.values():
        for key, values in payloads[0].items():
            if isinstance(values, np.ndarray):
                parts = [p[key] for p in payloads if isinstance(p.get(key), np.ndarray)]
                np.concatenate(parts)
            elif hasattr(values, "codes"):
                np.concatenate([p[key].codes for p in payloads if hasattr(p.get(key), "codes")])
    return round(1000 * (time.perf_counter() - t0), 2)


def _encode_ms(frames: dict) -> float:
    """Time of encoding every driver's frame-tier row (the background writer's frame part)."""
    from tif1.core_utils.frame_codec import encode_driver_row

    by_driver: dict[str, list] = {}
    for (driver, lap), frame in frames.items():
        by_driver.setdefault(driver, []).append((lap, frame))
    t0 = time.perf_counter()
    for laps in by_driver.values():
        encode_driver_row(laps)
    return round(1000 * (time.perf_counter() - t0), 2)


def _child(lib: str, session_name: str, isolation: bool, laps: int, driver: str) -> None:
    import tif1

    session = tif1.get_session(YEAR, GP, session_name, lib=lib)
    refs = session._telemetry_lap_refs(session.laps)
    if laps:
        refs = [ref for ref in refs if ref[0] == driver][:laps]
    _requests, missing, tels = session._fetch_telemetry_batch_from_refs(refs)
    arrays = sum(type(v).__name__ == "ndarray" for _d, _l, p in tels for v in p.values())
    out: dict[str, object] = {"laps": len(tels), "missing": len(missing), "arrays": arrays}
    frames: dict = {}
    for name in ("first", "second"):
        frames = {}
        t0, c0 = time.perf_counter(), time.process_time()
        session._frames_from_payloads(tels, frames)
        out[f"{name}_ms"] = round(1000 * (time.perf_counter() - t0), 2)
        out[f"{name}_cpu_ms"] = round(1000 * (time.process_time() - c0), 2)
        if name == "first":
            out["rss_mb"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)
    out["frames"] = len(frames)
    out["concat_ms"] = _concat_ms(tels)
    if lib == "pandas":  # the row encoder and the fingerprints know pandas frames only
        out["encode_ms"] = _encode_ms(frames)
        out["digest"], out["rows_digest"], out["rows_bytes"] = _fingerprint(session, frames)
        if isolation:
            out["isolated"] = _isolated(session, tels, frames)
    print(json.dumps(out))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--control-src")
    parser.add_argument("--candidate-src", default="src")
    parser.add_argument("--lib", default="pandas", choices=["pandas", "polars"])
    parser.add_argument("--session", default="Race")
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--isolation", action="store_true")
    parser.add_argument("--laps", type=int, default=0)
    parser.add_argument("--driver", default="VER")
    parser.add_argument("--out")
    parser.add_argument("--child", action="store_true")
    args = parser.parse_args()
    if args.child:
        _child(args.lib, args.session, args.isolation, args.laps, args.driver)
        return
    arms = {"candidate": args.candidate_src}
    if args.control_src:
        arms = {"control": args.control_src, **arms}
    runs: dict[str, list[dict]] = {arm: [] for arm in arms}
    for i in range(args.reps):
        for arm in list(arms) if i % 2 == 0 else list(arms)[::-1]:
            source = str(Path(arms[arm]).resolve())
            env = dict(os.environ, PYTHONPATH=source, TIF1_OFFLINE_MODE="true")
            command = [sys.executable, __file__, "--child", "--lib", args.lib]
            command += ["--session", args.session] + ["--isolation"] * args.isolation
            command += ["--laps", str(args.laps), "--driver", args.driver]
            done = subprocess.run(command, env=env, capture_output=True, text=True, check=False)
            if done.returncode != 0:
                raise SystemExit(f"{arm} failed: {done.stderr[-3000:]}")
            runs[arm].append(json.loads(done.stdout.strip().splitlines()[-1]))
    summary: dict[str, object] = {"lib": args.lib, "session": args.session, "reps": args.reps}
    for arm, records in runs.items():
        medians = {
            key: round(statistics.median(r[key] for r in records), 2)
            for key in (
                "first_ms",
                "second_ms",
                "first_cpu_ms",
                "second_cpu_ms",
                "rss_mb",
                "concat_ms",
                "encode_ms",
            )
            if key in records[0]
        }
        counts = ("laps", "frames", "arrays", "missing", "isolated")
        summary[arm] = medians | {key: records[0].get(key) for key in counts}
        print(arm, json.dumps(summary[arm]), flush=True)
    if len(runs) == 2:
        control, candidate = runs["control"], runs["candidate"]
        for key in ("first_ms", "second_ms"):
            won = sum(b[key] < a[key] for a, b in zip(control, candidate, strict=True))
            summary[f"{key}_pairs_won"] = f"{won}/{args.reps}"
        for key in ("digest", "rows_digest", "rows_bytes") if args.lib == "pandas" else ():
            seen = [{r.get(key) for r in records} for records in (control, candidate)]
            summary[f"{key}_equal"] = seen[0] == seen[1]
            summary[f"{key}_stable"] = len(seen[1]) == 1
        print(json.dumps({k: v for k, v in summary.items() if k not in runs}), flush=True)
    if args.out:
        Path(args.out).write_text(json.dumps(summary, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()

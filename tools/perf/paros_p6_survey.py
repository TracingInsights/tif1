"""Paros P6: do ``tel.v3`` and ``session.v1.bin`` hold on every season?

What it does, per sampled session of the public data repositories
(``TracingInsights/{year}``, 2018 to 2026, read from jsDelivr):

- downloads the session's small files and the lap telemetry JSON of a few
  drivers (or of all), at most 8 requests at a time, and keeps nothing on disk
  but one small result file per driver (``<work>/units/*.json``);
- encodes each driver with ``tif1.core_utils.columnar_telemetry`` exactly as
  ``tools/data/encode_driver_telemetry.py`` does, decodes every file with the
  three decoders of that tool (whole-file native, column by column around the
  native kernels, numpy twins) and compares every lap with the JSON decode
  (mapping bits, pandas frame, polars frame): the tool's own ``--verify``;
- records, per file: size, rows, the encoding each channel got, the bytes of
  each channel (zstd -19 of its buffers alone), the share of residuals that
  are zero, the decoders' CPU time;
- Paros P13: records per driver ``exact`` and ``exact_before_p13``, the zero
  residuals of ``x``/``y``/``z``/``distance`` with the encoder as it is and
  without the start tie-break and the pad rows (``distance`` counts its
  ``integ`` and spline residuals together), and ``file_bytes_before_p13``;
  ``--labels`` picks sample entries by their ``year event session`` label;
- encodes the session bundle with ``tools/data/encode_session_bundle.py``
  (``from_session_dir`` on a temporary copy of the folder layout) and verifies
  it.

How to run (on the sandbox, from the tree's root; needs ``tif1-native`` with
the ``tel_*`` kernels)::

    python tools/perf/paros_p6_survey.py --work out/p6 --budget-s 480      # goes on where it stopped
    python tools/perf/paros_p6_survey.py --work out/p6 --only 2018         # a part of the sample
    python tools/perf/paros_p6_survey.py --work out/p6 --report P6_survey.json

Pitfalls:

- The sample (``SAMPLE``) names events as the season's schedule does; a
  session folder that does not exist is recorded as ``missing`` and skipped.
- Decoder times are CPU seconds of the calling thread (best of 3): they hold
  beside another job, a wall time would not.
- The byte count of a channel is the zstd frame of its buffers alone: the
  channels of a file add up to a little more than the file.
- The gzip size is what jsDelivr sends for ``Accept-Encoding: gzip``.
- It stops by itself at ``--max-download-mb`` (sum over all runs of a work
  folder) and at ``--budget-s`` (per run); run it again to go on.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import gzip
import json
import os
import shutil
import struct
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any
from urllib.parse import quote

os.environ.setdefault("POLARS_MAX_THREADS", "1")
os.environ.setdefault("OMP_NUM_THREADS", "1")
os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")

from tif1.core_utils.constants import COLUMNAR_CHUNK_LAPS

HERE = Path(__file__).resolve()
sys.path.insert(0, str(HERE.parents[1] / "data"))

CDN = "https://cdn.jsdelivr.net/gh/TracingInsights/{year}@main/{gp}/{session}/{path}"
STATS = "https://cdn.jsdelivr.net/gh/TracingInsights-Archive/Stats@main/{path}"
JSDELIVR_LIMIT = 20 * 1024 * 1024

# (year, event, session folder candidates, drivers: a count or "all", why it is in the sample)
SAMPLE: list[tuple[int, str, tuple[str, ...], int | str, str]] = [
    (2018, "Australian Grand Prix", ("Race",), "all", "first season, whole race"),
    (2018, "Australian Grand Prix", ("Qualifying",), 3, "old channels, qualifying"),
    (2018, "Australian Grand Prix", ("Practice 1",), 3, "old channels, practice"),
    (2018, "German Grand Prix", ("Race",), 3, "rain late in the race"),
    (2019, "German Grand Prix", ("Race",), 3, "wet race"),
    (2019, "Bahrain Grand Prix", ("Qualifying",), 3, "qualifying"),
    (2019, "Abu Dhabi Grand Prix", ("Practice 2",), 3, "practice"),
    (2020, "Turkish Grand Prix", ("Race",), 3, "wet race"),
    (2020, "Tuscan Grand Prix", ("Race",), 3, "two red flags"),
    (2020, "Austrian Grand Prix", ("Practice 2",), 3, "practice"),
    (2021, "Belgian Grand Prix", ("Race",), "all", "three laps behind the safety car, red flag"),
    (2021, "Hungarian Grand Prix", ("Race",), "all", "red flag, five cars out on lap 1"),
    (2021, "British Grand Prix", ("Sprint Qualifying", "Sprint"), 3, "first sprint"),
    (2021, "Saudi Arabian Grand Prix", ("Qualifying",), 3, "qualifying"),
    (2022, "Bahrain Grand Prix", ("Race",), 3, "new cars"),
    (2022, "Japanese Grand Prix", ("Race",), 3, "wet race, red flag"),
    (2022, "Austrian Grand Prix", ("Sprint",), 3, "sprint"),
    (2022, "Monaco Grand Prix", ("Practice 1",), 3, "practice"),
    (2023, "Australian Grand Prix", ("Race",), 3, "three red flags"),
    (2023, "Dutch Grand Prix", ("Race",), 3, "wet race, red flag"),
    (2023, "Belgian Grand Prix", ("Sprint Shootout",), 3, "sprint shootout"),
    (2023, "Las Vegas Grand Prix", ("Practice 1",), "all", "eight minutes, missing drivers"),
    (2023, "Bahrain Grand Prix", ("Qualifying",), 3, "qualifying"),
    (2024, "São Paulo Grand Prix", ("Race",), "all", "wet race, red flag, whole race"),
    (2024, "Chinese Grand Prix", ("Sprint Qualifying",), 3, "sprint qualifying"),
    (2024, "Monaco Grand Prix", ("Race",), 3, "red flag on lap 1"),
    (2024, "Bahrain Grand Prix", ("Practice 3",), 3, "practice"),
    (2025, "Bahrain Grand Prix", ("Race",), 3, "the reference weekend"),
    (2025, "Australian Grand Prix", ("Race",), 3, "wet race"),
    (2025, "Belgian Grand Prix", ("Sprint",), 3, "sprint"),
    (2025, "Bahrain Grand Prix", ("Practice 2",), 3, "practice"),
    (2026, "Australian Grand Prix", ("Race",), 3, "new cars"),
    (2026, "Australian Grand Prix", ("Qualifying",), 3, "22 cars, qualifying"),
    (2026, "Chinese Grand Prix", ("Sprint",), 3, "sprint"),
    (2026, "Pre-Season Testing 1", ("Practice 1",), 3, "testing"),
    (2026, "Abu Dhabi Grand Prix", ("Race",), "all", "newest race, whole race"),
]

_GATE = threading.BoundedSemaphore(4)  # two processes: 8 requests at a time
RETRIED: dict[int, int] = {}  # status of the failed attempt -> requests that then succeeded
FORBIDDEN: list[str] = []


def fetch(url: str) -> tuple[int, int, bytes]:
    """``(status, bytes on the wire, decoded body)``; 0 for a failure that is not an answer."""
    request = urllib.request.Request(
        url, headers={"Accept-Encoding": "gzip", "User-Agent": "python-urllib"}
    )
    status = 0
    for attempt in range(6):
        try:
            with _GATE, urllib.request.urlopen(request, timeout=40) as response:
                body = response.read()
                wire = len(body)
                if response.headers.get("Content-Encoding") == "gzip":
                    body = gzip.decompress(body)
                if attempt:
                    RETRIED[status] = RETRIED.get(status, 0) + 1
                return response.status, wire, body
        except urllib.error.HTTPError as e:
            status = e.code
            if e.code == 404:
                return 404, 0, b""
            if e.code == 403 and not FORBIDDEN:  # jsDelivr answers 403 now and then: keep one body
                FORBIDDEN.append(f"{url}: {e.read()[:300]!r}")
        except (OSError, EOFError):
            status = -1
        time.sleep(min(8.0, 0.5 * 2**attempt))
    return status, 0, b""


def session_url(year: int, gp: str, session: str, path: str) -> str:
    return CDN.format(year=year, gp=quote(gp), session=quote(session), path=quote(path))


def unit_name(year: int, gp: str, session: str, driver: str) -> str:
    return f"{year}_{gp}_{session}_{driver}.json".replace(" ", "-").replace("/", "-")


# -- one session: the small files, the lap lists, the bundle -------------------------


def survey_session(year: int, gp: str, sessions: tuple[str, ...], work: Path) -> dict[str, Any]:
    """Fetch the session's members, list its laps, encode and verify its bundle."""
    import encode_session_bundle as tool

    from tif1.core_utils.session_bundle import SESSION_MEMBERS, decode_bundle, encode_bundle

    out: dict[str, Any] = {"year": year, "gp": gp, "tried": list(sessions)}
    for session in sessions:
        status, wire, body = fetch(session_url(year, gp, session, "drivers.json"))
        if status == 200:
            break
    else:
        return {**out, "missing": True, "status": status}
    out["session"] = session
    members: dict[str, tuple[int, int, bytes]] = {"drivers.json": (status, wire, body)}
    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        rest = [name for name in SESSION_MEMBERS if name != "drivers.json"]
        members.update(
            zip(
                rest,
                pool.map(lambda n: fetch(session_url(year, gp, session, n)), rest),
                strict=True,
            )
        )
    out["members"] = {name: [got[0], got[1], len(got[2])] for name, got in members.items()}
    downloaded = sum(got[1] for got in members.values())

    drivers = [row.get("driver") for row in json.loads(body).get("drivers", [])]
    out["drivers"] = drivers
    laps: dict[str, list[int]] = {}
    laptimes = members["session_laptimes.json"]
    if laptimes[0] == 200:
        payload = json.loads(laptimes[2])
        codes = payload.get("source_driver") or payload.get("drv") or []
        for code, lap in zip(codes, payload.get("lap", []), strict=False):
            if isinstance(lap, int | float) and lap == lap:  # noqa: PLR0124 - NaN test
                laps.setdefault(str(code), []).append(int(lap))
    else:  # older layouts: one laptimes file per driver
        for driver in drivers:
            status, wire, body = fetch(session_url(year, gp, session, f"{driver}/laptimes.json"))
            downloaded += wire
            if status == 200:
                values = json.loads(body).get("lap", [])
                laps[driver] = [int(v) for v in values if isinstance(v, int | float) and v == v]  # noqa: PLR0124
    out["laps"] = {driver: sorted(set(numbers)) for driver, numbers in laps.items()}

    # The bundle, through the tool's own folder reader.
    scratch = Path(tempfile.mkdtemp(prefix="p6b", dir=work))
    try:
        folder = scratch / "repo" / gp / session
        folder.mkdir(parents=True)
        for name, (status, _wire, body) in members.items():
            if status == 200:
                (folder / name).write_bytes(body)
        stats_dir = scratch / "stats"
        status, wire, events = fetch(STATS.format(path=f"{year}/events.json"))
        downloaded += wire
        stats_wire = wire
        names: list[str] = []
        if status == 200:
            (stats_dir / str(year)).mkdir(parents=True)
            (stats_dir / str(year) / "events.json").write_bytes(events)
            names = tool.stats_names(year, gp, session, tool._races(events))
            for name in names[1:]:
                relative = name.removeprefix(tool.STATS_PREFIX)
                status, wire, stats_body = fetch(STATS.format(path=quote(relative)))
                downloaded += wire
                out["classification"] = [relative, status, wire]
                if status == 200:
                    stats_wire += wire
                    target = stats_dir / relative
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_bytes(stats_body)
        out["stats_names"] = names
        entries, absent = tool.from_session_dir(year, folder, stats_dir)
        t0 = time.perf_counter()
        blob = encode_bundle(entries, absent=absent, built_at=1.0e9)
        encode_s = time.perf_counter() - t0
        problem = None
        try:
            tool.verify(blob, entries, absent)
        except AssertionError as e:
            problem = str(e)
        t0 = time.thread_time()
        for _ in range(5):
            decode_bundle(blob)
        out["bundle"] = {
            "bytes": len(blob),
            "entries": {name: len(value) for name, value in entries.items()},
            "absent": absent,
            "wire_gzip": sum(got[1] for got in members.values() if got[0] == 200) + stats_wire,
            "gzip6": sum(len(gzip.compress(value, 6)) for value in entries.values()),
            "encode_s": round(encode_s, 3),
            "decode_ms": round((time.thread_time() - t0) / 5 * 1e3, 3),
            "verify_error": problem,
            "over_limit": len(blob) > JSDELIVR_LIMIT,
        }
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    out["downloaded"] = downloaded
    return out


# -- one driver: download, encode, verify, measure ----------------------------------


def _buffers_of(node: Any) -> list[list[Any]]:
    """Every ``[dtype, offset, count]`` (or ``[..., delta order]``) descriptor below ``node``."""
    if isinstance(node, list):
        if len(node) in (3, 4) and isinstance(node[0], str) and isinstance(node[1], int):
            return [node]
        return []
    if isinstance(node, dict):
        return [found for value in node.values() for found in _buffers_of(value)]
    return []


def analyse_file(blob: bytes) -> dict[str, Any]:
    """Header facts of one file: rows, encodings, bytes per channel, exact residuals."""
    import numpy as np
    import zstandard

    from tif1.core_utils import columnar_telemetry as ct

    body = ct._decompress(blob)
    (header_len,) = struct.unpack_from("<I", body, 0)
    header = json.loads(bytes(body[4 : 4 + header_len]))
    start = 4 + header_len
    start += -start % 8
    buffers = body[start:]
    compressor = zstandard.ZstdCompressor(level=19)

    def packed(descriptors: list[list[Any]]) -> int:
        raw = b"".join(
            bytes(buffers[offset : offset + count * np.dtype(dtype).itemsize])
            for dtype, offset, count, *_delta in descriptors
        )
        return len(compressor.compress(raw)) if raw else 0

    laps = header["laps"]
    rows = sum(entry["arrays"].get("time", ["", 0])[1] for entry in laps)
    json_keys: dict[str, int] = {}
    for entry in laps:
        for key in entry.get("json") or {}:
            json_keys[key] = json_keys.get(key, 0) + 1
    columns: dict[str, Any] = {}
    for descriptor in header["columns"]:
        name = descriptor["key"] if descriptor["kind"] != "i8" else descriptor["key"] + ":i8"
        if descriptor["kind"] == "dict":
            name = descriptor["key"]
        info: dict[str, Any] = {"enc": descriptor["enc"], "bytes": packed(_buffers_of(descriptor))}
        total = 0
        zero = 0
        for part in ("res", "spl"):
            if part in descriptor:
                values = ct._buffer(descriptor[part], buffers)
                total += int(values.size)
                zero += int(np.count_nonzero(values == 0))
                info[part + "_width"] = values.dtype.itemsize
        if total:
            info["res"] = total
            info["res_zero"] = zero
        columns[name] = info
    anchors = None
    if header.get("anchors") is not None and rows:
        mask = np.unpackbits(ct._buffer(header["anchors"], buffers), count=rows)
        anchors = int(mask.sum())
    return {
        "bytes": len(blob),
        "raw": len(body),
        "header": header_len,
        "laps": len(laps),
        "rows": rows,
        "anchors": anchors,
        "dates": header.get("dates") is not None,
        "keys": sorted({",".join(entry["keys"]) for entry in laps}),
        "json_keys": json_keys,
        "columns": columns,
    }


def _exact_rows(analysed: Any) -> dict[str, list[int]]:
    """Per predicted spline channel: [residuals that are zero, residuals] over the files."""
    out: dict[str, list[int]] = {}
    for info in analysed:
        for key in ("x", "y", "z", "distance"):
            column = info["columns"].get(key, {})
            pair = out.setdefault(key, [0, 0])
            pair[0] += column.get("res_zero", 0)
            pair[1] += column.get("res", 0)
    return out


def survey_driver(job: tuple[int, str, str, str, list[int], str]) -> dict[str, Any]:
    """Download one driver's laps, encode, verify with every decoder, measure."""
    year, gp, session, driver, lap_numbers, _work = job
    import encode_driver_telemetry as tool

    from tif1.core_utils import json_utils
    from tif1.core_utils.columnar_telemetry import encode_driver_files

    out: dict[str, Any] = {"year": year, "gp": gp, "session": session, "driver": driver}
    out["listed"] = len(lap_numbers)
    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        got = list(
            pool.map(
                lambda lap: fetch(session_url(year, gp, session, f"{driver}/{lap}_tel.json")),
                lap_numbers,
            )
        )
    out["download_s"] = round(time.perf_counter() - t0, 2)
    out["retried"] = {str(k): v for k, v in RETRIED.items()}
    out["forbidden_body"] = FORBIDDEN[:1]
    RETRIED.clear()
    tels: dict[int, dict[str, Any]] = {}
    raws: dict[int, bytes] = {}
    bad: list[list[Any]] = []
    wire = json_bytes = 0
    for lap, (status, size, body) in zip(lap_numbers, got, strict=True):
        if status != 200:
            bad.append([lap, f"http {status}"])
            continue
        try:
            tels[lap] = tool._tel_of(body)
        except Exception as e:
            bad.append([lap, f"{type(e).__name__}: {e}"[:120]])
            wire += size
            continue
        raws[lap] = body
        wire += size
        json_bytes += len(body)
    out.update(laps=len(tels), bad=bad, wire_gzip=wire, json_bytes=json_bytes)
    out["downloaded"] = sum(size for _status, size, _body in got)
    if not tels:
        return out

    t0 = time.perf_counter()
    c0 = time.process_time()
    try:
        files = encode_driver_files(tels)
    except Exception as e:
        out["encode_error"] = f"{type(e).__name__}: {e}"[:300]
        return out
    out["encode_s"] = round(time.perf_counter() - t0, 2)
    out["encode_cpu_s"] = round(time.process_time() - c0, 2)

    names = ("file", "columns", "numpy")
    failures: dict[str, list[str]] = {name: [] for name in names}
    decode_ms: dict[str, float] = dict.fromkeys(names, 0.0)
    analysed: dict[str, Any] = {}
    t0 = time.perf_counter()
    for file_name, blob in files.items():
        analysed[file_name] = analyse_file(blob)
        first = int(file_name.split(".")[2])
        expected = {lap for lap in tels if first <= lap < first + COLUMNAR_CHUNK_LAPS}
        took_native = False
        if json_utils.NATIVE_TEL_DECODE_FILE is not None:
            from tif1.core_utils import columnar_telemetry as ct

            try:
                json_utils.NATIVE_TEL_DECODE_FILE(
                    ct._decompress(blob), json_utils.DictionaryChannel
                )
                took_native = True
            except ValueError:
                pass
        analysed[file_name]["native_file_decoder"] = took_native
        for name, decode in zip(names, tool._DECODERS, strict=True):
            best = None
            decoded = None
            for _ in range(1 if name == "numpy" else 3):
                c0 = time.thread_time()
                try:
                    decoded = decode(blob)
                except Exception as e:
                    failures[name].append(f"{file_name}: {type(e).__name__}: {e}"[:200])
                    break
                spent = time.thread_time() - c0
                best = spent if best is None else min(best, spent)
            if decoded is None:
                continue
            decode_ms[name] += (best or 0.0) * 1e3
            analysed[file_name].setdefault("decode_ms", {})[name] = round((best or 0.0) * 1e3, 3)
            if set(decoded) != expected:
                failures[name].append(f"{file_name}: laps {sorted(set(decoded) ^ expected)}")
            for lap, tel in decoded.items():
                if lap not in tels:
                    continue
                try:
                    tool._verify_lap(
                        driver, lap, tels[lap], tel, tool._frames(tels[lap], driver, lap)
                    )
                except Exception as e:
                    failures[name].append(f"{type(e).__name__}: {e}"[:200])
    out["verify_s"] = round(time.perf_counter() - t0, 2)
    out["failures"] = {name: found[:5] for name, found in failures.items()}
    out["failed"] = {name: len(found) for name, found in failures.items()}
    out["decode_ms"] = {name: round(value, 2) for name, value in decode_ms.items()}
    out["files"] = analysed
    out["file_bytes"] = sum(len(blob) for blob in files.values())
    from tif1.core_utils import columnar_telemetry as codec

    parts = getattr(codec, "_ENCODER_PARTS", None)
    if parts is not None:  # Paros P11: the same files without the v3 parts (about v2's bytes)
        codec._ENCODER_PARTS = frozenset()
        try:
            out["file_bytes_no_parts"] = sum(map(len, encode_driver_files(tels).values()))
        finally:
            codec._ENCODER_PARTS = parts
    out["exact"] = _exact_rows(analysed.values())
    if parts is not None and {"start_tie", "pads"} <= parts:
        # Paros P13: the files without the start tie-break and the pad rows (P11's encoder)
        codec._ENCODER_PARTS = parts - {"start_tie", "pads"}
        try:
            before = encode_driver_files(tels)
        finally:
            codec._ENCODER_PARTS = parts
        out["file_bytes_before_p13"] = sum(map(len, before.values()))
        out["exact_before_p13"] = _exact_rows(analyse_file(blob) for blob in before.values())
    out["largest_file"] = max(len(blob) for blob in files.values())
    return out


# -- driver -------------------------------------------------------------------------


def pick(drivers: list[str], laps: dict[str, list[int]], count: int | str) -> list[str]:
    """All drivers, or ``count`` of them spread over the list (first, middle, last...)."""
    if count == "all" or len(drivers) <= int(count):
        return drivers
    count = int(count)
    with_laps = [d for d in drivers if laps.get(d)] or drivers
    step = (len(with_laps) - 1) / max(count - 1, 1)
    return list(dict.fromkeys(with_laps[round(i * step)] for i in range(count)))


def run(args: argparse.Namespace) -> int:
    work = Path(args.work)
    units = work / "units"
    units.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + args.budget_s

    def downloaded() -> int:
        return sum(
            json.loads(p.read_text(encoding="utf-8")).get("downloaded", 0)
            for p in units.glob("*.json")
        )

    total = downloaded()
    with concurrent.futures.ProcessPoolExecutor(2) as pool:
        for year, gp, sessions, count, why in SAMPLE:
            label = f"{year} {gp} {sessions[0]}"
            if args.only and args.only not in label:
                continue
            if args.labels and label not in args.labels.split(";"):
                continue
            if time.monotonic() > deadline:
                print("budget used: run again", flush=True)
                return 3
            if total > args.max_download_mb * 1e6:
                print("download limit reached", flush=True)
                return 4
            head = units / unit_name(year, gp, sessions[0], "_session")
            if head.exists():
                info = json.loads(head.read_text(encoding="utf-8"))
            else:
                info = survey_session(year, gp, sessions, work)
                info["why"] = why
                head.write_text(json.dumps(info), encoding="utf-8")
                total += info.get("downloaded", 0)
            if info.get("missing"):
                print(f"{label}: no drivers.json (http {info.get('status')})", flush=True)
                continue
            session = info["session"]
            chosen = pick(info["drivers"], info["laps"], args.drivers or count)
            info["sampled"] = sorted(set(info.get("sampled", [])) | set(chosen))
            head.write_text(json.dumps(info), encoding="utf-8")
            jobs = [
                (year, gp, session, driver, info["laps"].get(driver, []), str(work))
                for driver in chosen
                if not (units / unit_name(year, gp, sessions[0], driver)).exists()
            ]
            pending = {pool.submit(survey_driver, job): job for job in jobs}
            for future in concurrent.futures.as_completed(pending):
                job = pending[future]
                try:
                    result = future.result()
                except Exception as e:
                    result = {"year": year, "gp": gp, "session": session, "driver": job[3]}
                    result["crash"] = f"{type(e).__name__}: {e}"[:300]
                (units / unit_name(year, gp, sessions[0], job[3])).write_text(
                    json.dumps(result), encoding="utf-8"
                )
                total += result.get("downloaded", 0)
                failed = result.get("failed", {})
                print(
                    f"{label} {job[3]}: {result.get('laps', 0)} laps, "
                    f"{result.get('file_bytes', 0) / 1e3:.0f} KB of {result.get('wire_gzip', 0) / 1e3:.0f} KB, "
                    f"encode {result.get('encode_s', 0)} s, verify {result.get('verify_s', 0)} s, "
                    f"failed {failed}, bad {len(result.get('bad', []))}"
                    + (
                        f", {result.get('crash') or result.get('encode_error')}"
                        if "crash" in result or "encode_error" in result
                        else ""
                    ),
                    flush=True,
                )
            if time.monotonic() > deadline and jobs:
                print("budget used: run again", flush=True)
                return 3
    print(f"sample done, {total / 1e6:.0f} MB downloaded in all runs", flush=True)
    return 0


def report(args: argparse.Namespace) -> int:
    """Join the unit files into one JSON (one record per session) and print a table."""
    units = Path(args.work) / "units"
    sessions: dict[str, dict[str, Any]] = {}
    for path in sorted(units.glob("*.json")):
        unit = json.loads(path.read_text(encoding="utf-8"))
        if unit.get("missing"):
            sessions[f"{unit['year']} {unit['gp']} {unit['tried'][0]}"] = unit
            continue
        key = f"{unit['year']} {unit['gp']} {unit['session']}"
        record = sessions.setdefault(key, {"drivers_done": {}})
        if "members" in unit:
            record.update(unit)
        else:
            record["drivers_done"][unit["driver"]] = unit
    print(
        "| session | drivers | laps | gzip JSON MB | tel.v3 MB | share | largest file KB | "
        "rows/lap | failed | bad laps | encode s/lap | decode ms/file: file, columns, numpy |"
    )
    print("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for key, record in sessions.items():
        if record.get("missing"):
            print(f"| {key} | no such folder | | | | | | | | | | |")
            continue
        done = [u for u in record["drivers_done"].values() if u.get("files")]
        if not done:
            print(f"| {key} | 0 with telemetry | | | | | | | | | | |")
            continue
        laps = sum(u["laps"] for u in done)
        files = [f for u in done for f in u["files"].values()]
        wire = sum(u["wire_gzip"] for u in done)
        size = sum(u["file_bytes"] for u in done)
        failed = sum(sum(u["failed"].values()) for u in done)
        bad = sum(len(u.get("bad", ())) for u in record["drivers_done"].values())
        crashed = sorted(d for d, u in record["drivers_done"].items() if u.get("crash"))
        if crashed:
            print(f"crashed in {key}: {', '.join(crashed)}", file=sys.stderr)
        # Files a reader would ask for (a listed lap) that the encoder cannot write (no lap JSON).
        lost = 0
        for driver, unit in record["drivers_done"].items():
            asked = {(lap - 1) // 10 * 10 + 1 for lap in record["laps"].get(driver, [])}
            lost += len(asked - {int(name.split(".")[2]) for name in unit.get("files", {})})
        record["files_asked_but_absent"] = lost
        record["odd_lap_numbers"] = sorted(
            {lap for laps in record["laps"].values() for lap in laps if lap < 1}
        )
        ms = [
            sum(f.get("decode_ms", {}).get(name, 0.0) for f in files) / len(files)
            for name in ("file", "columns", "numpy")
        ]
        print(
            f"| {key} | {len(done)} of {len(record.get('drivers', []))} | {laps} | {wire / 1e6:.2f} | "
            f"{size / 1e6:.2f} | {size / wire:.1%} | {max(u['largest_file'] for u in done) / 1e3:.0f} | "
            f"{sum(f['rows'] for f in files) / laps:.0f} | {failed} | {bad} ({lost} files) | "
            f"{sum(u['encode_s'] for u in done) / laps:.3f} | {ms[0]:.1f}, {ms[1]:.1f}, {ms[2]:.1f} |"
        )
    channel_table(sessions)
    bundle_table(sessions)
    p13_table(sessions)
    Path(args.report).write_text(json.dumps(sessions), encoding="utf-8")
    return 0


def p13_table(sessions: dict[str, dict[str, Any]]) -> None:
    """Paros P13: zero residuals and bytes without and with the start tie-break and pad rows."""
    rows = []
    for key, record in sessions.items():
        done = [u for u in record.get("drivers_done", {}).values() if "exact_before_p13" in u]
        if not done:
            continue
        cells = []
        for name in ("x", "y", "z", "distance"):
            shares = []
            for field in ("exact_before_p13", "exact"):
                zero = sum(u[field][name][0] for u in done)
                total = sum(u[field][name][1] for u in done)
                shares.append(f"{zero / total:.1%}" if total else "-")
            cells.append(" -> ".join(shares))
        before = sum(u["file_bytes_before_p13"] for u in done)
        after = sum(u["file_bytes"] for u in done)
        rows.append(
            f"| {key} | {len(done)} | {' | '.join(cells)} | {before / 1e3:.0f} -> "
            f"{after / 1e3:.0f} KB ({after / before - 1:+.1%}) |"
        )
    if not rows:
        return
    print()
    print("| session | drivers | x exact | y exact | z exact | distance exact | bytes |")
    print("|---|---|---|---|---|---|---|")
    print("\n".join(rows))


CHANNELS = (
    "time",
    "rpm",
    "speed",
    "throttle",
    "DistanceToDriverAhead",
    "x",
    "y",
    "z",
    "distance",
    "rel_distance",
    "acc_x",
    "acc_y",
    "acc_z",
)


def channel_table(sessions: dict[str, dict[str, Any]]) -> None:
    """Per session and channel: bytes per row, the encodings chosen, the exact residuals."""
    print("\nbytes per row; encodings (files); residuals that are zero\n")
    print(
        "| session | car rows | dates | native file decoder | "
        + " | ".join(CHANNELS)
        + " | other |"
    )
    print("|---|---|---|---|" + "---|" * (len(CHANNELS) + 1))
    for key, record in sessions.items():
        files = [
            f for u in record.get("drivers_done", {}).values() for f in u.get("files", {}).values()
        ]
        rows = sum(f["rows"] for f in files)
        if not rows:
            continue
        cells = []
        for channel in CHANNELS:
            found = [f["columns"][channel] for f in files if channel in f["columns"]]
            if not found:
                cells.append("absent")
                continue
            encodings: dict[str, int] = {}
            for column in found:
                encodings[column["enc"]] = encodings.get(column["enc"], 0) + 1
            residuals = sum(column.get("res", 0) for column in found)
            zero = sum(column.get("res_zero", 0) for column in found)
            cell = f"{sum(column['bytes'] for column in found) / rows:.2f} "
            cell += ",".join(f"{name}:{count}" for name, count in sorted(encodings.items()))
            if residuals:
                cell += f" {zero / residuals:.0%}"
            cells.append(cell)
        other = sum(
            column["bytes"]
            for f in files
            for name, column in f["columns"].items()
            if name not in CHANNELS
        )
        anchors = sum(f["anchors"] or 0 for f in files)
        print(
            f"| {key} | {anchors / rows:.0%} | {sum(f['dates'] for f in files)}/{len(files)} | "
            f"{sum(f['native_file_decoder'] for f in files)}/{len(files)} | "
            + " | ".join(cells)
            + f" | {other / rows:.2f} |"
        )


def bundle_table(sessions: dict[str, dict[str, Any]]) -> None:
    """Per session: the bundle against the files as served."""
    print(
        "\n| session | members (http) | absent | Stats entries | files gzip KB | bundle KB | decode ms | verify |"
    )
    print("|---|---|---|---|---|---|---|---|")
    for key, record in sessions.items():
        bundle = record.get("bundle")
        if not bundle:
            continue
        members = " ".join(str(value[0]) for value in record["members"].values())
        stats = [name.rsplit("/", 1)[-1] for name in bundle["entries"] if name.startswith("stats/")]
        print(
            f"| {key} | {members} | {len(bundle['absent'])} | {', '.join(stats) or 'none'} | "
            f"{bundle['wire_gzip'] / 1e3:.1f} | {bundle['bytes'] / 1e3:.1f} | {bundle['decode_ms']} | "
            f"{bundle['verify_error'] or 'ok'} |"
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--work", required=True, help="folder for the result files")
    parser.add_argument(
        "--only", help="only sample entries whose 'year event session' contains this"
    )
    parser.add_argument("--drivers", type=int, help="drivers per session instead of the sample's")
    parser.add_argument(
        "--labels",
        help="only these sample entries: 'year event session' labels joined by ';' (Paros P13)",
    )
    parser.add_argument("--budget-s", type=float, default=480.0)
    parser.add_argument("--max-download-mb", type=float, default=1400.0)
    parser.add_argument("--report", help="write the joined results to this JSON and print a table")
    args = parser.parse_args()
    return report(args) if args.report else run(args)


if __name__ == "__main__":
    raise SystemExit(main())

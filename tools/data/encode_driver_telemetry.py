"""Encode a session's lap telemetry JSON into per-driver columnar files (``tel.v3``).

The data repositories (``TracingInsights/{year}``) publish one
``{driver}/{lap}_tel.json`` per lap. This tool writes, next to them, the
files ``{driver}/tel.v3.{first}.bin`` (ten laps each, ``first`` = 1, 11,
21...) that tif1 reads first on a cold telemetry wave (format:
``design/TELEMETRY_COLUMNAR_FORMAT.md``, codec:
``tif1.core_utils.columnar_telemetry``).

Sources:

- ``--json-dir DIR``: a session folder of the data repository
  (``DIR/{driver}/{lap}_tel.json``; ``.json.gz`` too): what the pipeline runs
  on after a session;
- ``--repo-dir DIR``: many sessions, every ``DIR/{GP}/{Session}`` folder of a
  ``{year}`` repository checkout that holds lap files. The files are written
  into the session folders (or under ``--out-dir`` as
  ``{GP}/{Session}/{driver}/``). A file that exists, holds exactly the laps
  of its source and was encoded with the same border laps (the lap before its
  first and after its last, which give those laps their pad rows; the header's
  ``neighbours``) is skipped (``--force`` encodes it again), so a run that was
  stopped goes on where it stopped and writes what a fresh run writes. One
  line is printed per session;
- ``--cache DIR --year Y --gp GP --session S``: the ``telemetry_cache`` tier of a
  tif1 cache (the payloads tif1 fetched, re-serialized by orjson).

``--jobs N`` encodes N drivers at a time in worker processes (default 1). The
files do not depend on it. A driver's laps are read, encoded and released
one file (ten laps) at a time, so the memory per worker is a few laps.
Every file is written under a temporary name and renamed, so a stop never
leaves half a file.

Every file is encoded with the laps next to its borders as neighbours (pad
rows), read from the source; an unreadable neighbour means no pad rows there.

``--verify`` decodes every file, before it is written, with each decoder the
installed ``tif1-native`` allows: its whole-file decoder (``tel_decode_file``,
called directly, so a file it declines fails),
the column-by-column decoder around its prediction kernels, and the codec's
numpy twins, and checks, lap by lap, that every decoded mapping
equal the JSON decode bit for bit and that the pandas and polars frames built
from them equal the frames built from the JSON
(``assert_frame_equal(check_exact=True)`` / ``DataFrame.equals``). A file that
fails is not written, the run goes on and ends with exit code 1. The tool
needs ``tif1-native``: the files hold what the native decoder returns
(int64/float64 arrays, dictionary ``DriverAhead``), and the round trip is
checked against it.

Usage (from the repo root)::

    PYTHONPATH=src python tools/data/encode_driver_telemetry.py \\
        --json-dir "2025/Bahrain Grand Prix/Race" --out-dir out/ --verify --jobs 4
    PYTHONPATH=src python tools/data/encode_driver_telemetry.py \\
        --repo-dir 2025 --verify --jobs 4

Pitfalls: the skip rule of ``--repo-dir`` compares lap numbers, not values: use
``--force`` for a session whose lap files were published again with other
values. Do not run two encoders on the same folder at the same time. A file
whose laps no longer exist in the source is reported and left alone.
"""

from __future__ import annotations

import argparse
import gzip
import multiprocessing
import signal
import sqlite3
import struct
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote

import numpy as np

from tif1.cache import _decode_sqlite_value
from tif1.core_utils import columnar_telemetry, json_utils
from tif1.core_utils.columnar_telemetry import decode_driver_file, encode_driver_file
from tif1.core_utils.constants import columnar_chunk_first_lap, columnar_file_name
from tif1.core_utils.json_codec import codec
from tif1.core_utils.json_utils import DictionaryChannel, decode_telemetry_payload

_FILE_GLOB = "tel.v*.bin"


def _tel_of(raw: bytes) -> dict[str, Any]:
    """The ``tel`` mapping of a lap payload (``{"tel": ...}`` or the bare mapping)."""
    data = decode_telemetry_payload(raw)
    if not isinstance(data, dict):
        raise ValueError("payload is not a JSON object")
    tel = data.get("tel", data)
    if not isinstance(tel, dict):
        raise ValueError("payload has no 'tel' object")
    return tel


@dataclass(frozen=True)
class DriverJob:
    """One driver of one session: where its laps are and where its files go."""

    session: str
    driver: str
    json_dir: Path | None = None  # {session}/{driver}: {lap}_tel.json[.gz]
    cache: tuple[Path, int, str, str] | None = None  # cache dir, year, gp, session
    out_dir: Path | None = None  # the driver's folder of tel.v3.{first}.bin
    level: int = 19
    verify: bool = False
    skip_existing: bool = False


@dataclass
class DriverResult:
    """What one driver added to its session's line."""

    laps: int = 0
    written: int = 0
    skipped: int = 0
    json_bytes: int = 0
    file_bytes: int = 0
    stale: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def _lap_files(folder: Path) -> dict[int, Path]:
    """Lap number -> lap file of a driver folder (``.json.gz`` wins over ``.json``)."""
    laps: dict[int, Path] = {}
    for path in sorted(folder.glob("*_tel.json*")):
        stem = path.name.removesuffix(".gz").removesuffix("_tel.json")
        if stem.isdigit():
            laps[int(stem)] = path
    return laps


def _read_lap_file(path: Path) -> bytes:
    raw = path.read_bytes()
    return gzip.decompress(raw) if path.suffix == ".gz" else raw


class _Source:
    """The lap payloads of one driver, read a few laps at a time."""

    def __init__(self, job: DriverJob) -> None:
        self._files: dict[int, Path] | None = None
        self._conn: sqlite3.Connection | None = None
        self._key: tuple[int, str, str, str] | None = None
        if job.json_dir is not None:
            self._files = _lap_files(job.json_dir)
            self.laps = sorted(self._files)
        elif job.cache is not None:
            cache_dir, year, gp, session = job.cache
            uri = f"file:{(cache_dir / 'cache.sqlite').as_posix()}?mode=ro"
            self._conn = sqlite3.connect(uri, uri=True)
            self._key = (year, quote(unquote(gp)), session, job.driver)
            rows = self._conn.execute(
                "SELECT lap FROM telemetry_cache"
                " WHERE year = ? AND gp = ? AND session = ? AND driver = ?",
                self._key,
            )
            self.laps = sorted({int(lap) for (lap,) in rows})
        else:
            raise ValueError("a driver job needs a source")

    def read(self, laps: list[int]) -> dict[int, bytes]:
        """The raw JSON of ``laps``."""
        if self._files is not None:
            return {lap: _read_lap_file(self._files[lap]) for lap in laps}
        assert self._conn is not None
        assert self._key is not None
        out: dict[int, bytes] = {}
        marks = ",".join("?" * len(laps))
        rows = self._conn.execute(
            "SELECT lap, data FROM telemetry_cache"
            f" WHERE year = ? AND gp = ? AND session = ? AND driver = ? AND lap IN ({marks})",
            (*self._key, *laps),
        )
        for lap, data in rows:
            raw = _decode_sqlite_value(data)
            out[int(lap)] = raw if isinstance(raw, bytes) else raw.encode("utf-8")
        return out

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()


def _file_header(blob: bytes) -> dict[str, Any] | None:
    try:
        body = columnar_telemetry._decompress(blob)
        (size,) = struct.unpack_from("<I", body, 0)
        header = codec.loads(bytes(body[4 : 4 + size]))
    except (ValueError, KeyError, TypeError, struct.error):
        return None
    return header if isinstance(header, dict) else None


def file_laps(blob: bytes) -> list[int] | None:
    """The lap numbers a ``tel.v3`` file holds, or None when it is not a readable file."""
    header = _file_header(blob)
    try:
        return None if header is None else [int(entry["lap"]) for entry in header["laps"]]
    except (KeyError, TypeError, ValueError):
        return None


def file_neighbours(blob: bytes) -> list[int | None] | None:
    """The border laps (before the first, after the last) the file was encoded with, or None."""
    header = _file_header(blob)
    found = None if header is None else header.get("neighbours")
    return found if isinstance(found, list) else None


def _border_laps(laps: list[int], present: set[int]) -> list[int | None]:
    """The lap before the first and after the last of a file, when the source has them."""
    first, last = laps[0] - 1, laps[-1] + 1
    return [first if first in present else None, last if last in present else None]


def _neighbour_tels(source: _Source, border: list[int | None]) -> dict[int, dict[str, Any]]:
    """The border laps' ``tel`` mappings; an unreadable one is left out (no pad rows there)."""
    out: dict[int, dict[str, Any]] = {}
    for lap in border:
        if lap is None:
            continue
        try:
            raws = source.read([lap])
            if lap in raws:
                out[lap] = _tel_of(raws[lap])
        except Exception:  # a neighbour only adds pad rows
            continue
    return out


def _same(expected: dict[str, Any], actual: dict[str, Any]) -> str | None:
    """None when ``actual`` equals ``expected`` bit for bit, else the first difference."""
    if list(expected) != list(actual):
        return f"keys {list(expected)} != {list(actual)}"
    for key, value in expected.items():
        got = actual[key]
        if isinstance(value, np.ndarray):
            if not isinstance(got, np.ndarray) or got.dtype != value.dtype:
                return f"{key}: dtype"
            if got.view(np.uint8).tobytes() != value.view(np.uint8).tobytes():
                return f"{key}: values"
        elif isinstance(value, DictionaryChannel):
            if not isinstance(got, DictionaryChannel) or got.categories != value.categories:
                return f"{key}: categories"
            if not np.array_equal(got.codes, value.codes):
                return f"{key}: codes"
        elif got != value or type(got) is not type(value):
            return f"{key}: value"
    return None


def _frames(tel: dict[str, Any], driver: str, lap: int) -> tuple[Any, Any]:
    """The pandas and the polars frame of a lap mapping."""
    from tif1.core_utils.helpers import _create_telemetry_df

    return (
        _create_telemetry_df(tel, driver, lap, "pandas"),
        _create_telemetry_df(tel, driver, lap, "polars"),
    )


def _verify_lap(
    driver: str, lap: int, expected: dict[str, Any], actual: dict[str, Any], want: tuple[Any, Any]
) -> None:
    """Raise AssertionError unless ``actual`` and its frames equal the JSON decode's."""
    import pandas as pd
    import polars as pl

    problem = _same(expected, actual)
    if problem is not None:
        raise AssertionError(f"{driver} lap {lap}: {problem}")
    got_pandas, got_polars = _frames(actual, driver, lap)
    want_pandas, want_polars = want
    pd.testing.assert_frame_equal(got_pandas, want_pandas, check_exact=True)
    if got_polars is None and want_polars is None:
        # No polars frame from the JSON either: a lap of under nine samples whose acc_y and acc_z
        # are longer than the lap (the 2026 pipeline's smoothing). The channels above are equal.
        return
    if not (
        isinstance(got_polars, pl.DataFrame)
        and isinstance(want_polars, pl.DataFrame)
        and got_polars.schema == want_polars.schema
        and got_polars.equals(want_polars)
    ):
        raise AssertionError(f"{driver} lap {lap}: polars frames differ")


_NATIVE_KERNELS = tuple(name for name in dir(json_utils) if name.startswith("NATIVE_TEL_"))


def _decode_without(names: tuple[str, ...]) -> Any:
    """A decoder that runs with the native handles ``names`` hidden."""

    def decode(blob: bytes) -> dict[int, dict[str, Any]]:
        saved = {name: getattr(json_utils, name) for name in names}
        try:
            for name in names:
                setattr(json_utils, name, None)
            return decode_driver_file(blob)
        finally:
            for name, kernel in saved.items():
                setattr(json_utils, name, kernel)

    return decode


def _decode_whole_file(blob: bytes) -> dict[int, dict[str, Any]]:
    """The whole-file native decoder alone: a file it declines fails the check.

    ``decode_driver_file`` falls back to the column decoder when
    ``tel_decode_file`` raises ``ValueError``, which would hide a file the
    native decoder cannot read.
    """
    native = json_utils.NATIVE_TEL_DECODE_FILE
    if native is None:
        return decode_driver_file(blob)
    return native(columnar_telemetry._decompress(blob), DictionaryChannel)


# The whole-file decoder (when installed), the column-by-column decoder around
# the native kernels, and the numpy twins (the client without the kernels).
_DECODERS = (
    _decode_whole_file,
    _decode_without(("NATIVE_TEL_DECODE_FILE",)),
    _decode_without(_NATIVE_KERNELS),
)


def verify_file(driver: str, blob: bytes, tels: dict[int, dict[str, Any]]) -> None:
    """Raise AssertionError unless every decoder gives back ``tels`` from ``blob``."""
    want = {lap: _frames(tel, driver, lap) for lap, tel in tels.items()}
    for decode in _DECODERS:
        decoded = decode(blob)
        if sorted(decoded) != sorted(tels):
            raise AssertionError(f"{driver}: laps {sorted(decoded)} != {sorted(tels)}")
        for lap, actual in decoded.items():
            _verify_lap(driver, lap, tels[lap], actual, want[lap])


def _write(target: Path, blob: bytes) -> None:
    """Write ``blob`` to ``target`` so that a stop never leaves half a file."""
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(target.name + ".tmp")
    partial.write_bytes(blob)
    partial.replace(target)


def encode_driver(job: DriverJob) -> DriverResult:
    """Encode, verify and write the files of one driver (runs in a worker process)."""
    result = DriverResult()
    try:
        source = _Source(job)
    except (OSError, sqlite3.Error, ValueError) as error:
        result.errors.append(f"{job.driver}: {type(error).__name__}: {error}")
        return result
    groups: dict[int, list[int]] = {}
    for lap in source.laps:
        groups.setdefault(columnar_chunk_first_lap(lap), []).append(lap)
    result.laps = len(source.laps)
    names = {columnar_file_name(first) for first in groups}
    if job.out_dir is not None and job.out_dir.is_dir():
        result.stale = sorted(
            path.name for path in job.out_dir.glob(_FILE_GLOB) if path.name not in names
        )
    present = set(source.laps)
    for first, laps in sorted(groups.items()):
        name = columnar_file_name(first)
        target = None if job.out_dir is None else job.out_dir / name
        # the laps next to the file's borders give its first and last lap their pad rows
        border = _border_laps(laps, present)
        try:
            if job.skip_existing and target is not None and target.is_file():
                existing = target.read_bytes()
                if file_laps(existing) == laps and file_neighbours(existing) == border:
                    result.skipped += 1
                    result.file_bytes += len(existing)
                    continue
            raws = source.read(laps)
            if raws.keys() != set(laps):  # the cache was cleared meanwhile
                raise ValueError(f"laps {sorted(set(laps) - raws.keys())} are gone from the source")
            tels = {lap: _tel_of(raw) for lap, raw in raws.items()}
            neighbours = _neighbour_tels(source, border)
            blob = encode_driver_file(tels, level=job.level, neighbours=neighbours)
            if job.verify:
                verify_file(job.driver, blob, tels)
            if target is not None:
                _write(target, blob)
        except Exception as error:  # this file is not written; the other files go on
            result.errors.append(f"{job.driver}/{name}: {type(error).__name__}: {error}")
            continue
        result.written += 1
        result.json_bytes += sum(len(raw) for raw in raws.values())
        result.file_bytes += len(blob)
    source.close()
    return result


def _cache_drivers(cache_dir: Path, year: int, gp: str, session: str) -> list[str]:
    conn = sqlite3.connect(f"file:{(cache_dir / 'cache.sqlite').as_posix()}?mode=ro", uri=True)
    rows = conn.execute(
        "SELECT DISTINCT driver FROM telemetry_cache WHERE year = ? AND gp = ? AND session = ?",
        (year, quote(unquote(gp)), session),
    )
    drivers = sorted(driver for (driver,) in rows)
    conn.close()
    return drivers


def _session_drivers(folder: Path) -> list[Path]:
    """The driver folders of a session folder that hold lap files."""
    return sorted(
        child
        for child in folder.iterdir()
        if child.is_dir() and next(child.glob("*_tel.json*"), None) is not None
    )


def _session_jobs(args: argparse.Namespace) -> list[tuple[str, list[DriverJob]]]:
    """``(label, driver jobs)`` per session, in the order of the lines printed."""
    shared = {"level": args.level, "verify": args.verify}
    if args.cache is not None:
        label = f"{args.year}/{unquote(args.gp)}/{args.session}"
        source = (args.cache, args.year, args.gp, args.session)
        return [
            (
                label,
                [
                    DriverJob(
                        label,
                        driver,
                        cache=source,
                        out_dir=None if args.out_dir is None else args.out_dir / driver,
                        **shared,
                    )
                    for driver in _cache_drivers(*source)
                ],
            )
        ]
    if args.json_dir is not None:
        label = args.json_dir.as_posix()
        return [
            (
                label,
                [
                    DriverJob(
                        label,
                        folder.name,
                        json_dir=folder,
                        out_dir=None if args.out_dir is None else args.out_dir / folder.name,
                        **shared,
                    )
                    for folder in _session_drivers(args.json_dir)
                ],
            )
        ]
    sessions: list[tuple[str, list[DriverJob]]] = []
    for folder in sorted(path for path in args.repo_dir.glob("*/*") if path.is_dir()):
        drivers = _session_drivers(folder)
        if not drivers:
            continue
        relative = folder.relative_to(args.repo_dir)
        label = f"{args.repo_dir.name}/{relative.as_posix()}"
        out = folder if args.out_dir is None else args.out_dir / relative
        sessions.append(
            (
                label,
                [
                    DriverJob(
                        label,
                        driver.name,
                        json_dir=driver,
                        out_dir=out / driver.name,
                        skip_existing=not args.force,
                        **shared,
                    )
                    for driver in drivers
                ],
            )
        )
    return sessions


def _ignore_interrupt() -> None:
    """Workers leave Ctrl-C to the main process, which stops handing out drivers."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--json-dir", type=Path, help="session folder of lap JSON files")
    source.add_argument("--repo-dir", type=Path, help="{year} checkout: every {GP}/{Session}")
    source.add_argument("--cache", type=Path, help="tif1 cache directory (cache.sqlite)")
    parser.add_argument("--year", type=int)
    parser.add_argument("--gp", help="event name (as in the CDN path)")
    parser.add_argument("--session", help="session name (as in the CDN path)")
    parser.add_argument("--out-dir", type=Path, help="write {driver}/tel.v3.{first}.bin here")
    parser.add_argument("--level", type=int, default=19, help="zstd level (default 19)")
    parser.add_argument("--verify", action="store_true", help="decode and compare every lap")
    parser.add_argument("--jobs", type=int, default=1, help="worker processes (default 1)")
    parser.add_argument("--force", action="store_true", help="--repo-dir: encode existing files")
    args = parser.parse_args(argv)

    if not json_utils.NATIVE_TELEMETRY_DECODER_AVAILABLE:
        print("tif1-native is required (pip install tif1-native)", file=sys.stderr)
        return 2
    if args.verify and not json_utils.native_columnar_decoder_available():
        # an older build (0.3.0 reads tel.v2 only) would leave the native decoders unchecked
        print("--verify needs tif1-native >= 0.4.0 (the tel.v3 decoders)", file=sys.stderr)
        return 2
    if args.cache is not None and not (args.year and args.gp and args.session):
        parser.error("--cache needs --year, --gp and --session")
    sessions = _session_jobs(args)
    jobs = [job for _label, drivers in sessions for job in drivers]
    if not jobs:
        print("no lap telemetry found", file=sys.stderr)
        return 1

    t0 = time.perf_counter()
    pool = None
    if args.jobs > 1 and len(jobs) > 1:
        # "spawn" on every platform: the workers never inherit threads or locks
        pool = ProcessPoolExecutor(
            min(args.jobs, len(jobs)),
            mp_context=multiprocessing.get_context("spawn"),
            initializer=_ignore_interrupt,
        )
        results = pool.map(encode_driver, jobs)
    else:
        results = map(encode_driver, jobs)
    many = args.repo_dir is not None
    failed = False
    total = DriverResult()
    mark = t0
    try:
        for label, drivers in sessions:
            done = DriverResult()
            session_failed = False
            for job in drivers:
                result = next(results)
                for name in ("laps", "written", "skipped", "json_bytes", "file_bytes"):
                    setattr(done, name, getattr(done, name) + getattr(result, name))
                    setattr(total, name, getattr(total, name) + getattr(result, name))
                for name in result.stale:
                    print(f"{label}/{job.driver}/{name}: no laps in the source", file=sys.stderr)
                for error in result.errors:
                    print(f"ERROR {label}/{error}", file=sys.stderr)
                    session_failed = True
            now = time.perf_counter()
            if many:
                print(
                    f"{label}: {len(drivers)} drivers, {done.laps} laps, "
                    f"{done.written} files written, {done.skipped} skipped, "
                    f"{done.file_bytes / 1e6:.2f} MB"
                    + (", FAILED" if session_failed else "")
                    + (
                        ", written files verified exact"
                        if args.verify and done.written and not session_failed
                        else ""
                    )
                    + f" in {now - mark:.1f} s",
                    flush=True,
                )
            mark = now
            failed = failed or session_failed
    except KeyboardInterrupt:
        print("stopped: run the same command again to go on", file=sys.stderr)
        return 130
    finally:
        if pool is not None:
            pool.shutdown(wait=True, cancel_futures=True)
    elapsed = time.perf_counter() - t0
    if many:
        print(
            f"{len(sessions)} sessions, {total.written} files written, {total.skipped} skipped, "
            f"{total.file_bytes / 1e6:.2f} MB in {elapsed:.1f} s",
            file=sys.stderr,
        )
    else:
        print(
            f"{len(jobs)} drivers, {total.laps} laps -> {total.written} files, "
            f"{total.file_bytes / 1e6:.2f} MB (JSON {total.json_bytes / 1e6:.2f} MB uncompressed)"
            + (", verified exact" if args.verify and not failed else "")
            + f" in {elapsed:.1f} s"
        )
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
